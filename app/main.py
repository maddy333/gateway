import logging
import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI
from redis.asyncio import Redis
import httpx
import os

from app.config import settings
from app.gateway.proxy import router as proxy_router
from app.cache.semantic import SemanticCache
from app.limiter.ratelimit import RateLimiter
from app.resiliency.breaker import CircuitBreaker

# Prometheus and OpenTelemetry imports
from prometheus_client import make_asgi_app
from app.metrics import REQUEST_COUNT, REQUEST_LATENCY, CACHE_HIT_COUNT, RATE_LIMIT_COUNT, BREAKER_STATE_GAUGE

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("gateway.main")

# Setup OpenTelemetry
def setup_otel(app: FastAPI):
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
        
        otel_endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4317")
        
        resource = Resource.create(attributes={"service.name": settings.app_name})
        provider = TracerProvider(resource=resource)
        
        processor = BatchSpanProcessor(
            OTLPSpanExporter(endpoint=otel_endpoint, insecure=True)
        )
        provider.add_span_processor(processor)
        trace.set_tracer_provider(provider)
        
        FastAPIInstrumentor.instrument_app(app)
        logger.info("OpenTelemetry trace provider configured successfully.")
    except Exception as e:
        logger.warning(f"Failed to initialize OpenTelemetry tracing: {e}. Continuing without OTel.")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- Startup Actions ---
    logger.info("Initializing GenAI Gateway...")
    
    # 1. Connect to Redis / Valkey
    try:
        redis_client = Redis.from_url(settings.redis_url, decode_responses=True)
        # Test connection
        await redis_client.ping()
        logger.info("Successfully connected to Redis.")
    except Exception as e:
        logger.critical(f"Redis connection failed: {e}. Distributed caching and rate limiting will be bypassed.")
        redis_client = None

    # 2. Instantiate Rate Limiter & Caching
    rate_limiter = RateLimiter(redis_client)
    await rate_limiter.initialize()
    
    semantic_cache = SemanticCache(redis_client)
    
    # 3. Instantiate Circuit Breaker
    circuit_breaker = CircuitBreaker(
        name="primary-llm-breaker",
        failure_rate_threshold=settings.breaker_failure_rate_threshold,
        recovery_timeout_seconds=settings.breaker_recovery_timeout_seconds,
        consecutive_failures_limit=settings.breaker_consecutive_failures_limit
    )

    # 4. Setup single shared HTTPX AsyncClient with connection limits
    limits = httpx.Limits(max_keepalive_connections=50, max_connections=200)
    http_client = httpx.AsyncClient(limits=limits)

    # Store in app state
    app.state.redis = redis_client
    app.state.rate_limiter = rate_limiter
    app.state.semantic_cache = semantic_cache
    app.state.circuit_breaker = circuit_breaker
    app.state.http_client = http_client

    # Background task to sync breaker state with Prometheus Gauge
    async def update_breaker_gauge_task():
        while True:
            try:
                state_val = 0.0
                state_str = circuit_breaker.state.value
                if state_str == "OPEN":
                    state_val = 1.0
                elif state_str == "HALF_OPEN":
                    state_val = 0.5
                BREAKER_STATE_GAUGE.labels(provider="primary").set(state_val)
            except asyncio.CancelledError:
                break
            except Exception:
                pass
            await asyncio.sleep(2.0)
            
    # Start the background task
    bg_task = asyncio.create_task(update_breaker_gauge_task())

    yield

    # --- Shutdown Actions ---
    logger.info("Shutting down GenAI Gateway...")
    bg_task.cancel()
    try:
        await bg_task
    except asyncio.CancelledError:
        pass
    
    # Close HTTPX Client
    await http_client.aclose()
    
    # Close Redis client connection
    if redis_client:
        await redis_client.close()
        
    logger.info("Shutdown sequence complete.")

app = FastAPI(
    title=settings.app_name,
    version="1.0.0",
    lifespan=lifespan
)

# Initialize OTel tracing
setup_otel(app)

# Expose metrics endpoint (Prometheus ASGI mount)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

# Include gateway proxy router
app.include_router(proxy_router)

@app.get("/healthz")
async def health_check():
    return {"status": "healthy"}
