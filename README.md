# Tomato AI Platform
OpenAI-compatible multi-provider gateway with governance, routing experiments and a refund-resolution reference agent. Python 3.8+ local; Python 3.11 Docker. This is a single-process competition prototype, not a production multi-service cluster.

- Live deployment: https://tomato-ai-platform-29o5.onrender.com/
- Repository: https://github.com/vijayaraj2525/tomato-ai-platform
- API reference: `/docs`

## Setup
Create a virtual environment, install `requirements.txt`, copy `.env.example` to `.env`, and configure your own provider keys and random admin key. Never commit `.env`. Run:

```bash
python -m pip install -r requirements.txt
python -m pytest -q
python -m uvicorn app:app --host 0.0.0.0 --port 8000
```

Open `/`. The public overview and bounded demo do not require an admin key. For evaluation, enable `ENABLE_TEST_HOOKS=true` and create a fresh team key using `POST /api/eval/team` with optional `rpm`, `budget_inr` and `blocked_topics`. Enter that team key in the playground and refund-agent interface. Admin features require the deployment owner's administrator key; do not publish it. Use the Swagger UI for authenticated APIs. No real customer records are present.

## Feature status

| Area | Implemented behavior and scope |
| --- | --- |
| M1 Gateway | OpenAI/Gemini OpenAI-compatible endpoints; upstream SSE forwarding and tool-call deltas. Schema-constrained streaming buffers until validation; fallback only before first upstream event. |
| M2 Resilience | Cheapest, historical-fastest and configured-quality ordering; bounded retries, backoff, timeout, circuit cooldown and request-scoped chaos. Fastest uses historical end-to-end latency as proxy; not a production half-open breaker. |
| M3 Budgets | Team authentication, RPM, token and INR accounting; transactional per-attempt holds and reconciliation for completions, streaming, retries, repair, embeddings and shadow traffic. Team and service-wide limits enforced at admission. See ledger limitations below. |
| M4 Cache | Exact matches plus embedding cosine and conservative lexical/numeric checks; team and request-policy isolation, TTL and hit-rate metric. In-memory cache; no absolute semantic-equivalence guarantee. |
| M5 Guardrails | Phone/email/Aadhaar/PAN pattern redaction before upstream, including Devanagari numeric identifiers; blocked-topic keywords and JSON schema validation/repair. No raw prompts in traces. Text-only input; not comprehensive DLP. |
| M6 Registry/evals | Versioned templates, active promotion, variable substitution, datasets and background two-version/two-provider comparison. Eval jobs and datasets are in-memory. Accuracy uses exact match. |
| M7 Observability | Bounded asynchronous trace queue, SQLite store, latency percentiles, error/cache rates, spend by team, public aggregate overview. Trace loss possible under overload. |
| M8 Reference agent | Mock orders lookup tool, refund eligibility, no actual refund. Calls shared gateway logic in-process. |
| G1 Control plane | Team keys, limit/policy updates, usage, trace views, CSV export, interactive playground. |
| G2 Benchmark | 50 concurrent same-team SSE requests measured locally with real HTTPX/SSE parsing and simulated HTTP upstream transport. See measured results below. No claim of Render performance. |
| G3 Shadow traffic | Admin opt-in sample percentage; bounded background comparison of ordinary text completions against candidate provider, including status, latency, tokens, estimated cost and exact-text agreement. No tools, schema-repair or streaming shadow copies. |
| Bonus A/B | Opt-in per-request percentage assignment between providers, actual versus assigned route, latency, errors, usage and cost report. Explicit model requests bypass assignment. |
| Bonus MCP | Authenticated read-only legacy Streamable HTTP JSON-RPC endpoint at `/mcp`, with analytics tools. No full OAuth/session or latest-protocol compatibility claim. |
| Bonus Hindi PII | Devanagari phone and Aadhaar numeric patterns; not general Hindi named-entity detection. |

## Transactional budget ledger

For each billable provider attempt, SQLite `BEGIN IMMEDIATE` serializes budget admission. INR amounts are represented in integer micro-rupees (rounded up), with committed and outstanding reservations checked together. A provider request is sent only after the reservation transaction commits. On confirmed usage, settlement atomically records actual configured-price cost and provider tokens and clears the hold; settlement is idempotent. Definitive request rejection releases the hold. Timeout, cancellation or missing usage conservatively charges the reserved amount; uncertain tokens are shown separately from confirmed provider usage. Pending holds after a crash are retained for reconciliation rather than silently released. Budget edits cannot reduce limits below committed and reserved amounts.

`DAILY_SPEND_INR` and `LIFETIME_SPEND_INR` enforce additional shared ledger limits. `DAILY_PROVIDER_CALLS`, `DAILY_EVAL_TEAMS`, `DAILY_DEMO_CALLS`, `DAILY_SHADOW_CALLS`, request size and output cap provide additional protection. These are local admission guarantees for calculated reservation amounts, **not a guarantee of an external provider invoice**. The reservation amount uses UTF-8 input bytes plus framing allowance and capped output tokens. Provider tokenization, hidden reasoning, prices, currency exchange and billing may differ. If actual usage exceeds a hold, record it and expose `budget_overruns`; do not conceal incurred cost. Configure provider-side limits independently. Free Render storage resets may reset the ledger and daily/lifetime counters. The lifetime cap covers the V4 reservation ledger, not pre-upgrade spending. Migrated teams retain their historical spend and token totals.

## Routing experiment walkthrough

1. Connect an administrator on Teams & budgets. Create/select a test team and copy its key into the playground (not into the repository).
2. Open Routing experiments. Set A/B candidate percentage (e.g. 50) and candidate provider. The other provider is control; 0 disables the experiment. Send `model:auto` requests. The report groups assigned and actual providers. Fallback remains enabled. Caching is disabled for A/B traffic to avoid bias.
3. To test shadow traffic, set A/B to 0, shadow sample to 100 and candidate Gemini. Send an ordinary explicit OpenAI text completion. Refresh the experiment report after the asynchronous job finishes. Candidate output does not replace the primary answer. Both calls count against the team's budget. Exact text agreement is not an accuracy metric. Turn shadow sampling off after testing to save credits.
4. Use `GET/PUT /api/experiments/{team_id}`, `GET /api/experiments/{team_id}/report`, and `GET /api/budget/reservations` (admin only). `GET /v1/usage` exposes team committed and reserved usage, uncertain tokens and reservation overruns.
5. In the same UI, invoke `top_spending_team` (UTC yesterday by default; optional ISO date) or `platform_metrics` through MCP. `/mcp` supports legacy JSON-RPC `initialize`, `ping`, `tools/list`, `tools/call`, and notifications. Administrator bearer required; server is stateless with JSON responses and returns 405 for GET. Supported negotiated protocol revisions: 2025-03-26, 2025-06-18, 2025-11-25. This is a small read-only implementation, not a claim of conformance to the latest MCP transport revision. See https://modelcontextprotocol.io/specification/2025-11-25/basic/transports.

## Measured 50-stream benchmark (offline)

Reproduce with `python benchmark_streams.py`. The utility uses a temporary SQLite database and a simulated HTTP transport with synthetic SSE chunks and known usage; it never makes billable provider calls and does not target a public URL. The actual FastAPI gateway, HTTPX provider adapter, SSE parser, authentication, same-team rate checks, reservation/settlement, provider-attempt counters and trace queue execute. Fifty requests run concurrently; a barrier confirms 50 simultaneous upstream streams. Provider wait is measured separately and subtracted from ASGI-entry-to-first-body and ASGI-entry-to-completion durations; this excludes real network and client overhead. Nearest-rank p95. The included `benchmark-results.json` records a real local run (Python 3.13.5, Linux x86-64):

| Metric | Measured |
| --- | ---: |
| Concurrent requests / successful streams | 50 / 50 |
| Peak overlapping upstream streams | 50 |
| Actual provider-adapter attempts | 50 |
| First-chunk gateway overhead p50 | 4.866 ms |
| First-chunk gateway overhead p95 | 10.568 ms |
| Completion gateway overhead p95 | 11.829 ms |
| Elapsed / throughput | 0.439 s / 113.87 streams/s |

The local simulated-provider benchmark meets the 50 ms target. It is not a real provider network benchmark or a measured result on Render. Results vary by hardware and load.

## Validation and deployment

- 29 automated tests passed locally with simulated providers, covering the previous gateway tests plus concurrent reservation contention, idempotent settlement, global and lifetime limits, overrun reporting, missing usage, A/B assignment, explicit-model routing, shadow reporting/charging, tool-request shadow exclusion and authenticated MCP.
- `python verify_live.py https://tomato-ai-platform-29o5.onrender.com --admin` performs bounded real-provider smoke checks (including prompt/eval comparison). `python verify_v4.py https://tomato-ai-platform-29o5.onrender.com` checks the new experiments, reservation settlement and MCP. Both may spend credits; keys are entered privately. V4 real-provider/live validation remains required after deployment.
- Render environment variables: retain existing provider keys, model names and admin key; set `DAILY_SPEND_INR=25`, `LIFETIME_SPEND_INR=500`, `DAILY_SHADOW_CALLS=20`, and `MCP_ALLOWED_ORIGINS=https://tomato-ai-platform-29o5.onrender.com` if using browser MCP. Rotate any exposed credentials. Free hosting sleeps and has ephemeral storage; public metrics and budgets reflect current database lifetime. For durable evaluation, attach persistent storage or use a durable database. Default prices use $0.15/$0.60 OpenAI and $0.30/$2.50 Gemini per million input/output tokens; embedding price and USD/INR are configurable estimates, not a billing invoice. Confirm your actual pricing and quotas.

## AI usage log
AI assistance (ChatGPT): initial implementation, frontend redesign, documentation, test generation, troubleshooting and V3/V4 streaming, reservation, experiment, MCP and benchmark development. Developer performed Ubuntu setup, real-provider and gateway smoke tests, GitHub publishing and Render deployment. V4 automated tests and benchmark run with simulated providers; the developer must review and verify the live upgrade before certifying the submission.
