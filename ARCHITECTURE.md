# Architecture and engineering decisions

```mermaid
flowchart LR
 UI[Admin and public UI] --> Control[Control plane routes]
 Client[Team clients] --> GW[Gateway /v1/chat/completions]
 Agent[Refund agent] --> GW
 GW --> Guard[Authentication, RPM, PII, topic policy]
 Guard --> Cache[Team-isolated TTL cache]
 Guard --> Route[Policy / A-B assignment / circuit]
 Route --> Ledger[Atomic reserve and settle]
 Ledger --> O[OpenAI]
 Ledger --> G[Gemini]
 O --> SSE[Streaming / output validation]
 G --> SSE
 SSE --> Client
 SSE --> TQ[Bounded trace queue]
 TQ --> TW[Trace worker]
 SSE --> SQ[Opt-in shadow queue]
 SQ --> SW[Shadow comparison worker]
 SW --> Ledger
 Control --> DB[(SQLite WAL)]
 Ledger --> DB
 TW --> DB
 SW --> DB
 Control --> Eval[Background eval runner]
 Eval --> GW
 MCP[Read-only MCP tools] --> DB
```

These are logical components in one FastAPI process, not separately deployed microservices. Request latency includes auth, rate checks, redaction, cache, routing and budget admission. The provider response is forwarded as SSE after first-event prefetch; fallback is possible before first upstream event. Schema-constrained output is buffered for validation/repair. Mid-stream errors do not switch providers. Ordinary streaming requests no longer hold a per-team lock for the entire stream: atomic reservations allow same-team concurrency. Non-stream completion/cache coordination retains its in-process lock. The trace queue is bounded; trace and A/B inserts execute in a worker outside the response path. Shadow jobs execute asynchronously with their own attempt cap and budget reservations. No raw prompts or provider answers are stored in trace or experiment tables.

## Data model

| Table | Fields / role |
| --- | --- |
| teams | id, name, hashed key, RPM, budget, token budget, policy, blocked topics, spent micro-rupees, confirmed tokens |
| reservations | unique attempt ID, team/provider/kind/time, reserved micro-rupees/tokens, state, charged micro-rupees/tokens |
| daily_limits | UTC date, bucket, count |
| traces | request ID, team, provider, route, latency, tokens, estimated completion cost, cache/fallback/error flags |
| prompts | name, version, template, active flag |
| experiments | team, candidate routing percentage/provider, shadow percentage/provider |
| ab_results | team, timestamp, assigned and actual providers, error, latency, tokens, cost |
| shadow_results | team, primary and candidate providers, status, timing, usage, cost and exact text agreement |

Cache, circuit state, rate windows, datasets and eval jobs are process-local. The SQLite database uses WAL. The reservation ledger uses immediate write transactions to serialize admissions across concurrent streams and shadow calls. Money uses integer micro-rupees for exact local admission arithmetic; external bill estimates depend on provider token counts, prices and FX. Unknown usage retains a conservative charge; interrupted-process pending reservations remain held. Actual overrun is recorded. Provider-side billing limits remain essential, particularly because free Render can erase local storage. No monetary reservation can guarantee a third-party invoice when the billable token bound and rate are not contractually enforced by that provider.

## Routing / scaling trade-offs

A/B assignments are random per eligible request; explicit model selection wins, and the actual route is recorded separately from the assignment when fallback occurs. A/B requests bypass cache. Shadow traffic never executes tools, is opt-in, has a bounded queue and is excluded from primary response latency comparison except for shared-resource contention. Exact answer agreement does not establish correctness; use labeled eval datasets for accuracy. MCP tools only read analytics and require admin bearer authorization; legacy stateless JSON-RPC transport is intentionally small.

At 10x traffic, SQLite synchronous writes, in-process state, provider quotas and free-host CPU are likely bottlenecks. Production changes: separate gateway/control/worker services, shared durable Postgres ledger, Redis rate limits/cache/queue, connection pooling, durable eval jobs, distributed circuit breakers and OpenTelemetry tracing. The included local benchmark measures 50 concurrent streams using the actual gateway and simulated provider HTTP transport, not a deployed cluster.
