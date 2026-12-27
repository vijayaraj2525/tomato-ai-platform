# Tomato AI Platform
Prototype of an internal LLM gateway. Python 3.8+ local; Python 3.11 Docker.

## Setup
Create a virtual environment, install `requirements.txt`, copy `.env.example` to `.env`, set two provider keys and a random admin key. Run `python -m uvicorn app:app --host 0.0.0.0 --port 8000`. Open `/` or `/docs`. Admin login uses your configured admin key; create a team and use its returned key for the refund agent. For judges enable `ENABLE_TEST_HOOKS=true` only on the evaluation deployment; unrestricted team creation carries billing risk. Never commit credentials. Set provider spending caps independently. Run `python -m pytest -q`.

## Status and limitations
- M1: HTTP gateway and tool call passthrough for two OpenAI-compatible provider endpoints; SSE is buffered, not upstream live streaming. Both providers were verified on the earlier live deployment; rerun live smoke tests after changes.
- M2: policy-based ordering, retries, timeout, circuit cooldown, request-scoped chaos. Fastest policy uses historical successful non-cache, non-fallback request latency; this is not isolated upstream latency. Pricing/quality are configured assumptions.
- M3: team key, RPM, token and INR accounting from response usage. Checks before requests, so final request can exceed budget; no distributed reservation. Prices/FX estimates and embedding costs excluded.
- M4: team-isolated TTL cache with exact and conservative embedding matches; in-memory, no guarantee of semantic equivalence.
- M5: regex PII redaction, keyword topic policy, schema validation and repair; not comprehensive DLP.
- M6: versioned prompts/promotion; in-memory datasets and eval jobs; comparison isolates the requested provider (an unavailable provider fails the job), active templates can be selected with prompt_name and prompt_variables.
- M7: bounded async trace queue and SQLite dashboard; queue loss possible. No raw messages stored.
- M8: mock order lookup tool refund eligibility agent through shared gateway logic; not separate HTTP service and no actual refund.
- G1: team creation, limit/policy updates, team-scoped usage and traces, admin inventory, CSV trace export. G2/G3 and bonuses not implemented. No measured load results claimed.

## AI usage log
AI assistance (ChatGPT): initial implementation, frontend redesign, documentation, test generation and troubleshooting. Developer performed local setup, real-provider connectivity and gateway smoke tests, GitHub publishing and Render deployment. Upgrade tests use mocked providers; live verification of this upgrade is pending.

## Live deployment and evaluator access
- Live URL: https://tomato-ai-platform-29o5.onrender.com/
- Source: https://github.com/vijayaraj2525/tomato-ai-platform
- Public overview: actual aggregate trace counts, provider configuration and circuits, recent request activity; no team names, credentials or prompts are returned. Zero values are real empty-data values.
- Public playground: limited demo without a key. Use the required `POST /api/eval/team` hook for a fresh team key when enabled; enter that key in the authenticated playground and refund agent. Admin changes require the configured administrator key (not public).
- `GET /v1/models`, `GET /v1/usage`, `GET /v1/traces` (the latter two require a team key), `PATCH /api/teams/{id}` (admin only).
- `DAILY_PROVIDER_CALLS`, `DAILY_DEMO_CALLS`, `DAILY_EVAL_TEAMS` bound outbound attempts, demo requests and public team creation per UTC day. Request and output sizes are limited. These are not hard monetary caps; embedding charges, retries and actual provider pricing may differ. Free Render storage resets can reset counters; use provider-side limits and persistent storage for stronger protection.
- Free Render can sleep and loses local storage on restart. Dashboard figures reflect current database lifetime. Circuit state is in-process.
- Upgrade validation: 13 local tests pass with simulated providers; browser layout and navigation checked using mock overview data; real deployment verification is pending.
