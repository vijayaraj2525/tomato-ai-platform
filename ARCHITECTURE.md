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

## Public dashboard and governance additions
The public overview projects only aggregate trace fields; authenticated trace queries remain team-scoped or admin-only. The public demo uses a dedicated internal team and daily allowance. SQLite `daily_limits(day, bucket, count)` records provider attempts (including embedding calls), evaluation team creation and public demo requests; updates use an immediate transaction. These are bounded attempt counters, not a precise spending reservation system. Admin PATCH updates team policy and limits. Active prompt templates are resolved at request time; promotion does not need a restart. Historical latency is a proxy for fastest routing, not provider-only timing. The upgrade remains a single-process prototype; no load-test performance is claimed.
