import json
import time
import logging
from typing import Dict, Any, Optional
from fastapi import APIRouter, Request, Response, HTTPException, status
from fastapi.responses import StreamingResponse
import httpx

from app.config import settings
from app.cache.semantic import SemanticCache
from app.limiter.ratelimit import RateLimiter
from app.resiliency.breaker import CircuitBreaker, CircuitState
from app.metrics import REQUEST_COUNT, REQUEST_LATENCY, CACHE_HIT_COUNT, RATE_LIMIT_COUNT

logger = logging.getLogger(__name__)

router = APIRouter()

def estimate_tokens(text: str) -> int:
    """Fallback token estimation: ~4 characters per token."""
    return max(1, len(text) // 4)

def calculate_request_cost(prompt_tokens: int, completion_tokens: int) -> float:
    """Calculates request cost in USD based on prompt and completion token counts (cost is per 1000 tokens)."""
    prompt_cost = (prompt_tokens / 1000.0) * settings.cost_prompt_token_usd
    completion_cost = (completion_tokens / 1000.0) * settings.cost_completion_token_usd
    return prompt_cost + completion_cost

async def stream_generator(response: httpx.Response, tenant_id: str, rate_limiter: RateLimiter):
    """
    Generates streaming chunks from upstream response, forwarding them to the client.
    Attempts to estimate final token usage at the end of the stream to report to FinOps.
    """
    total_chunks_content = []
    try:
        async for chunk in response.aiter_bytes():
            yield chunk
            # Try to decode chunk to accumulate content for cost tracking
            try:
                chunk_str = chunk.decode("utf-8")
                total_chunks_content.append(chunk_str)
            except Exception:
                pass
    finally:
        await response.aclose()
        # Parse stream content to estimate completions tokens
        # Standard Server-Sent Events (SSE) format data chunks: "data: {...}"
        full_text = "".join(total_chunks_content)
        completion_tokens = 0
        prompt_tokens = 0
        
        # Look for usage details in the SSE lines
        for line in full_text.split("\n"):
            if line.startswith("data:") and "usage" in line:
                try:
                    data_json = json.loads(line[5:].strip())
                    usage = data_json.get("usage")
                    if usage:
                        prompt_tokens = usage.get("prompt_tokens", 0)
                        completion_tokens = usage.get("completion_tokens", 0)
                        break
                except Exception:
                    pass
                    
        # If usage wasn't found in stream metadata, estimate it
        if prompt_tokens == 0 or completion_tokens == 0:
            # Fallback estimation
            completion_tokens = estimate_tokens(full_text)
            # Default prompt tokens for stream fallback
            prompt_tokens = 20  
            
        estimated_cost = calculate_request_cost(prompt_tokens, completion_tokens)
        await rate_limiter.increment_budget(tenant_id, estimated_cost)
        logger.info(f"Stream completed. Estimated cost: ${estimated_cost:.6f} ({prompt_tokens} prompt tokens, {completion_tokens} completion tokens)")

@router.post("/v1/chat/completions")
@router.post("/v1/chat/completions/")
async def proxy_chat_completions(request: Request, response: Response):
    # 1. Extract Tenant ID and User Tier
    tenant_id = request.headers.get("X-Tenant-ID")
    if not tenant_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing required header 'X-Tenant-ID'"
        )
    
    tier = request.headers.get("X-User-Tier", "free").lower()
    if tier not in settings.tiers:
        tier = "free"

    # Fetch app components from FastAPI app state
    rate_limiter: RateLimiter = request.app.state.rate_limiter
    semantic_cache: SemanticCache = request.app.state.semantic_cache
    circuit_breaker: CircuitBreaker = request.app.state.circuit_breaker
    http_client: httpx.AsyncClient = request.app.state.http_client

    # 2. Check Rate Limits and Budget
    allowed, remaining, block_reason = await rate_limiter.check_rate_limit(tenant_id, tier)
    if not allowed:
        RATE_LIMIT_COUNT.labels(tenant_id=tenant_id, reason=block_reason or "unknown").inc()
        if block_reason == "budget":
            headers = {"Retry-After": "3600", "X-RateLimit-Limit": "0", "X-RateLimit-Remaining": "0"}
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"FinOps Daily Budget limit exceeded for tier '{tier}'. Access blocked until daily reset.",
                headers=headers
            )
        else:
            headers = {"Retry-After": "60", "X-RateLimit-Limit": "0", "X-RateLimit-Remaining": "0"}
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Rate limit exceeded for tier '{tier}'. Max concurrent requests reached.",
                headers=headers
            )

    # Add rate limiting headers to the response
    if remaining >= 0:
        response.headers["X-RateLimit-Limit"] = str(settings.tiers[tier].rate_limit_per_minute)
        response.headers["X-RateLimit-Remaining"] = str(remaining)

    # 3. Parse Request Body
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid JSON request body"
        )

    is_stream = body.get("stream", False)

    # 4. Check Semantic Cache (only for non-streaming requests)
    if not is_stream:
        cached_response = await semantic_cache.get(body)
        if cached_response:
            CACHE_HIT_COUNT.labels(tenant_id=tenant_id).inc()
            REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="cache", status_code="200").inc()
            response.headers["X-Cache"] = "HIT"
            response.headers["X-Gateway-Provider"] = "cache"
            # Return cached response directly
            return cached_response

    # Prepare forwarding headers and body
    forward_headers = {}
    for key, value in request.headers.items():
        if key.lower() not in ("host", "authorization", "x-tenant-id", "x-user-tier"):
            forward_headers[key] = value

    # 5. Route to Primary Provider (under Circuit Breaker)
    primary_allowed = await circuit_breaker.allow_request()
    
    use_fallback = not primary_allowed
    response_obj = None
    provider_used = "primary"

    if not use_fallback:
        # Clone headers and append primary authentication
        headers = forward_headers.copy()
        if settings.primary_provider_api_key:
            headers["Authorization"] = f"Bearer {settings.primary_provider_api_key}"

        # Adjust body for primary provider model
        payload = body.copy()
        payload["model"] = settings.primary_provider_model

        logger.info(f"Routing request for tenant {tenant_id} to primary provider.")
        start_time = time.time()
        try:
            # Make the async HTTP request to primary provider
            req = http_client.build_request(
                "POST",
                f"{settings.primary_provider_url}/v1/chat/completions",
                json=payload,
                headers=headers,
                timeout=settings.request_timeout_seconds
            )
            resp = await http_client.send(req, stream=is_stream)
            
            elapsed = time.time() - start_time
            REQUEST_LATENCY.labels(tenant_id=tenant_id, provider="primary").observe(elapsed)

            # Evaluate response to update circuit breaker
            if resp.status_code == 429 or resp.status_code >= 500:
                logger.warning(f"Primary provider failed with status {resp.status_code} in {elapsed:.2f}s.")
                REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="primary", status_code=str(resp.status_code)).inc()
                await circuit_breaker.record_failure(f"HTTP {resp.status_code}")
                await resp.aclose()
                use_fallback = True
            elif elapsed > settings.request_timeout_seconds:
                logger.warning(f"Primary provider took {elapsed:.2f}s, exceeding timeout limit of {settings.request_timeout_seconds}s.")
                REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="primary", status_code="timeout").inc()
                await circuit_breaker.record_failure("Latency Timeout Spike")
                await resp.aclose()
                use_fallback = True
            else:
                # Success or client-side error (e.g. 400 Bad Request, 401 Unauthorized)
                REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="primary", status_code=str(resp.status_code)).inc()
                await circuit_breaker.record_success()
                response_obj = resp

        except (httpx.TimeoutException, httpx.NetworkError, Exception) as exc:
            elapsed = time.time() - start_time
            REQUEST_LATENCY.labels(tenant_id=tenant_id, provider="primary").observe(elapsed)
            status_str = "timeout" if isinstance(exc, httpx.TimeoutException) else "error"
            REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="primary", status_code=status_str).inc()
            logger.error(f"Connection exception to primary provider after {elapsed:.2f}s: {exc}")
            await circuit_breaker.record_failure(type(exc).__name__)
            use_fallback = True

    # 6. Fallback routing if Primary failed or is bypassed
    if use_fallback:
        logger.warning(f"Primary provider unavailable or breaker tripped. Routing request for tenant {tenant_id} to fallback provider.")
        provider_used = "fallback"
        
        headers = forward_headers.copy()
        if settings.fallback_provider_api_key:
            headers["Authorization"] = f"Bearer {settings.fallback_provider_api_key}"

        payload = body.copy()
        payload["model"] = settings.fallback_provider_model

        start_time_fallback = time.time()
        try:
            req = http_client.build_request(
                "POST",
                f"{settings.fallback_provider_url}/v1/chat/completions",
                json=payload,
                headers=headers,
                timeout=settings.request_timeout_seconds * 2.0  # Allow double timeout for fallback safety
            )
            resp = await http_client.send(req, stream=is_stream)
            elapsed_fallback = time.time() - start_time_fallback
            REQUEST_LATENCY.labels(tenant_id=tenant_id, provider="fallback").observe(elapsed_fallback)
            REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="fallback", status_code=str(resp.status_code)).inc()
            
            if resp.status_code >= 400:
                logger.error(f"Fallback provider also failed with status {resp.status_code}.")
                await resp.aclose()
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail=f"Both primary and fallback providers failed. Primary circuit status: {circuit_breaker.state.value}."
                )
            
            response_obj = resp
            
        except Exception as exc:
            elapsed_fallback = time.time() - start_time_fallback
            REQUEST_LATENCY.labels(tenant_id=tenant_id, provider="fallback").observe(elapsed_fallback)
            status_str = "timeout" if isinstance(exc, httpx.TimeoutException) else "error"
            REQUEST_COUNT.labels(tenant_id=tenant_id, tier=tier, provider="fallback", status_code=status_str).inc()
            logger.error(f"Connection exception to fallback provider: {exc}")
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=f"Connection failure on primary and fallback providers. Primary circuit status: {circuit_breaker.state.value}."
            )

    # 7. Formulate Response (Streaming vs. JSON)
    if is_stream:
        # Set headers for stream and return StreamingResponse
        headers = {
            "Content-Type": "text/event-stream",
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Gateway-Provider": provider_used,
            "X-Cache": "MISS"
        }
        return StreamingResponse(
            stream_generator(response_obj, tenant_id, rate_limiter),
            headers=headers
        )
    else:
        try:
            resp_data = response_obj.json()
        except Exception:
            logger.error("Failed to parse upstream response JSON")
            await response_obj.aclose()
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail="Invalid response JSON format from upstream provider."
            )
        finally:
            await response_obj.aclose()

        # Update cache (only on primary success, avoiding caching fallback if undesirable, or cache both)
        # We cache both to save costs regardless of backend provider
        await semantic_cache.set(body, resp_data)

        # Track usage cost and increment tenant budget spent
        usage = resp_data.get("usage", {})
        prompt_tokens = usage.get("prompt_tokens", 0)
        completion_tokens = usage.get("completion_tokens", 0)

        if prompt_tokens == 0 or completion_tokens == 0:
            # Fallback estimation if usage details are absent
            prompt_text = ""
            if body.get("messages"):
                prompt_text = " ".join([m.get("content", "") for m in body.get("messages")])
            prompt_tokens = estimate_tokens(prompt_text)
            
            completion_text = ""
            if resp_data.get("choices") and resp_data["choices"][0].get("message"):
                completion_text = resp_data["choices"][0]["message"].get("content", "")
            completion_tokens = estimate_tokens(completion_text)

        cost = calculate_request_cost(prompt_tokens, completion_tokens)
        await rate_limiter.increment_budget(tenant_id, cost)

        logger.info(f"Request finalized. Provider: {provider_used}. Cost: ${cost:.6f} ({prompt_tokens} prompt tokens, {completion_tokens} completion tokens)")

        # Inject custom response headers
        response.headers["X-Cache"] = "MISS"
        response.headers["X-Gateway-Provider"] = provider_used
        
        return resp_data

@router.get("/circuit/status")
async def get_circuit_status(request: Request):
    """Admin endpoint to inspect the current state of the circuit breaker."""
    circuit_breaker: CircuitBreaker = request.app.state.circuit_breaker
    return await circuit_breaker.get_status()
