from prometheus_client import Counter, Histogram, Gauge

# Counter for tracking requests (labeled by tenant, tier, destination provider, status code)
REQUEST_COUNT = Counter(
    "gateway_requests_total",
    "Total requests processed by the GenAI Gateway",
    ["tenant_id", "tier", "provider", "status_code"]
)

# Histogram for tracking latency (labeled by tenant, provider)
REQUEST_LATENCY = Histogram(
    "gateway_request_duration_seconds",
    "Latency of upstream calls through the gateway",
    ["tenant_id", "provider"],
    buckets=[0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0]
)

# Counter for tracking semantic cache hits
CACHE_HIT_COUNT = Counter(
    "gateway_cache_hits_total",
    "Total semantic cache hits",
    ["tenant_id"]
)

# Counter for tracking blocked rate limit hits
RATE_LIMIT_COUNT = Counter(
    "gateway_rate_limited_total",
    "Total requests rate-limited or budget blocked",
    ["tenant_id", "reason"]
)

# Gauge for tracking circuit breaker state (0 = CLOSED, 1 = OPEN, 0.5 = HALF_OPEN)
BREAKER_STATE_GAUGE = Gauge(
    "gateway_circuit_breaker_state",
    "Circuit breaker state (0 = CLOSED, 1 = OPEN, 0.5 = HALF_OPEN)",
    ["provider"]
)
