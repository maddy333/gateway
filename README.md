# Multi-Region Active-Active GenAI Gateway

An enterprise-grade, high-performance **GenAI API Gateway** designed for resilient LLM request routing, advanced distributed rate-limiting, daily budget caps (FinOps), and cost-cutting semantic caching. Built completely from scratch using a pure open-source Python stack (FastAPI, Redis, HTTPX, OpenTelemetry, and Prometheus).

---

## 🏗️ Architecture & Request Flow

The gateway intercepts client requests and pipes them through rate limits, budget checks, semantic cache checks, and circuit-breaker guarded model routes.

```
                  +-----------------------+
                  |  Client HTTP Request  |
                  +-----------+-----------+
                              | (X-Tenant-ID, X-User-Tier)
                              v
                +-------------+-------------+
                |  Rate Limiter & Budget    |  ==[ Redis ]
                +-------------+-------------+
                              |
                     [ Allowed? ] -- No --> [ Return 429 ]
                              | Yes
                +-------------v-------------+
                |    Semantic Cache Check   |  ==[ Redis ]
                +-------------+-------------+
                              |
                    [ Cache Hit? ] -- Yes -> [ Return Cached Reply ]
                              | No
                +-------------v-------------+
                |    Circuit Breaker Check  |
                +-------------+-------------+
                              |
                     [ State CLOSED? ]
                       /         \
                 Yes  /           \  No (Breaker OPEN / Short-circuit)
                     v             v
       +-------------+------+   +--+------------------+
       | Primary LLM (vLLM) |   | Fallback LLM (OpenAI)|
       +-------------+------+   +--+------------------+
                     |             |
           [ Success / Failure? ]   |
             /             \       |
     Success/               \Fail  |
           v                 v     |
      [ Store Cache ]    [ Trip ]  |
      [ Track Budget ]----->-------+
```

---

## 📈 FinOps Cost-Savings Breakdown

LLM costs scale linearly with prompt and response length. In enterprise setups, **30-40% of queries** are repeated or highly redundant. 

### 1. Semantic Hashing Optimization
The gateway normalizes and hashes (SHA-256) incoming request payloads:
* Removes whitespace, normalizes model names, and sorts keys.
* Generates a unique key: `cache:semantic:<sha256-hash>`.
* Caches responses in Redis for 24 hours.
* **Result**: Bypasses the upstream LLM completely for identical prompts, reducing LLM costs to **$0.00** for cached items and delivering sub-millisecond latencies.

### 2. Daily Budget Enforcement
FinOps settings are configured in `app/config.py`. For every successful response, the gateway parses token usage (`usage.prompt_tokens` and `usage.completion_tokens`) or estimates it, computes the request price in USD, and increments a tenant's daily spent balance in Redis:
$$\text{Cost} = \left(\frac{\text{Prompt Tokens}}{1000} \times \text{Cost}_{\text{Prompt}}\right) + \left(\frac{\text{Completion Tokens}}{1000} \times \text{Cost}_{\text{Completion}}\right)$$

If a tenant reaches their tier's daily budget cap (e.g., $1.00/day for Free, $10.00/day for Standard, $100.00/day for Premium), all subsequent requests are blocked with `HTTP 429 (Daily Budget Exceeded)` until midnight.

---

## ⚡ Python Async Patterns

* **Shared Async Engine**: Utilizes a single global `httpx.AsyncClient` with connection pooling limits (`max_connections=200`, `max_keepalive_connections=50`) to prevent socket/port exhaustion.
* **Non-Blocking I/O**: Every I/O bound call (Redis queries, Lua scripts, HTTP calls to upstream models) uses Python's `async/await` syntax to yield control back to the event loop, maximizing throughput.
* **Atomic Scripting**: Uses Redis Lua scripts to update and check token buckets in a single atomic transaction on the Redis server, preventing race conditions under high concurrency.
* **Thread-Safe Circuit State**: Uses an `asyncio.Lock()` within the custom circuit breaker to ensure state transitions (Closed -> Open -> Half-Open -> Closed) are serial and thread-safe.

---

## ⚙️ Local Deployment Guide

### Prerequisites
* Docker and Docker Compose installed.
* Python 3.11+ (for local development/linting).

### Commands (via Makefile)
* **Build containers**: `make build`
* **Start gateway stack**: `make up` (Runs Gateway, Redis, Prometheus, Grafana, Mock Upstreams)
* **Stop gateway stack**: `make down`
* **Format & Lint code**: `make lint`

---

## 🧪 Testing Gateway Resiliency and Fallbacks

To make testing easier, the mock vLLM container (`app/mock_vllm.py`) is wired up with testing triggers based on user prompt inputs:

1. **Successful Primary Request**:
   ```bash
   curl -X POST http://localhost:8000/v1/chat/completions \
     -H "Content-Type: application/json" \
     -H "X-Tenant-ID: tenant-1" \
     -H "X-User-Tier: standard" \
     -d '{"model": "llama-3", "messages": [{"role": "user", "content": "hello world"}]}'
   ```
   *Expected Headers*: `X-Cache: MISS`, `X-Gateway-Provider: primary`.
   *Subsequent Call*: Returns `X-Cache: HIT`, `X-Gateway-Provider: cache`.

2. **Triggering Circuit Breaker (Timeout >2.0s)**:
   Submit a prompt containing the keyword `"trigger_delay"` multiple times:
   ```bash
   curl -X POST http://localhost:8000/v1/chat/completions \
     -H "Content-Type: application/json" \
     -H "X-Tenant-ID: tenant-1" \
     -H "X-User-Tier: standard" \
     -d '{"model": "llama-3", "messages": [{"role": "user", "content": "trigger_delay"}]}'
   ```
   *Expected Behavior*: The primary mock sleeps for 3s. The gateway times out at 2.0s, records a failure, and seamlessly falls back. After 3 consecutive timeouts, the breaker trips to `OPEN`, and all subsequent requests route to the fallback provider instantly.

3. **Triggering Upstream Errors**:
   Submit prompts containing `"trigger_429"` or `"trigger_500"`:
   * **`trigger_429`**: Simulates upstream rate limits, tripping the breaker.
   * **`trigger_500`**: Simulates upstream server crashes, tripping the breaker.

4. **Verify Prometheus Metrics**:
   Open `http://localhost:8000/metrics` or view Prometheus target states at `http://localhost:9090`.
