# Architecture
```mermaid
flowchart LR
 UI --> Control[FastAPI control routes]
 Client --> Gateway[Gateway routes]
 Agent --> Gateway
 Gateway --> OpenAI
 Gateway --> Gemini
 Gateway --> Cache[In-process cache]
 Gateway --> Queue[Async bounded queue]
 Queue --> Worker[Trace worker]
 Worker --> DB[(SQLite)]
 Control --> DB
 Control --> Evals[Async eval jobs]
 Evals --> Gateway
```
Logical components share one process; independent services are not yet deployed. Hot path includes auth, budget/RPM check, redaction, cache/provider, validation and accounting. Trace insertion is outside hot path. Per-team lock serializes requests, limits race conditions within one process and reduces throughput. Circuit opens after consecutive failures and permits requests after cooldown; it is not a strict half-open single probe. SQLite teams store key hash, policy, budgets and usage; prompts store name/version/template/active; traces store team/provider/route/cost/tokens/latency/error/fallback/cache metadata. Cache and jobs are volatile. At 10x traffic, per-team serialization, provider quotas and SQLite writes are bottlenecks. Production should separate services, use Redis atomic reservations and durable queue, Postgres, upstream SSE and measured routing statistics.
