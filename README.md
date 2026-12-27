# Tomato AI Platform
Prototype of an internal LLM gateway. Python 3.8+ local; Python 3.11 Docker.

## Setup
Create a virtual environment, install `requirements.txt`, copy `.env.example` to `.env`, set two provider keys and a random admin key. Run `python -m uvicorn app:app --host 0.0.0.0 --port 8000`. Open `/` or `/docs`. Admin login uses your configured admin key; create a team and use its returned key for the refund agent. For judges enable `ENABLE_TEST_HOOKS=true` only on the evaluation deployment; unrestricted team creation carries billing risk. Never commit credentials. Set provider spending caps independently. Run `python -m pytest -q`.

## Status and limitations
- M1: HTTP gateway and tool call passthrough for two OpenAI-compatible provider endpoints; SSE is buffered, not upstream live streaming. Real keys must be tested by operator.
- M2: policy-based ordering, retries, timeout, circuit cooldown, request-scoped chaos. Fastest policy currently uses failure count rather than measured latency; pricing/quality are configured assumptions.
- M3: team key, RPM, token and INR accounting from response usage. Checks before requests, so final request can exceed budget; no distributed reservation. Prices/FX estimates and embedding costs excluded.
- M4: team-isolated TTL cache with exact and conservative embedding matches; in-memory, no guarantee of semantic equivalence.
- M5: regex PII redaction, keyword topic policy, schema validation and repair; not comprehensive DLP.
- M6: versioned prompts/promotion; in-memory datasets and eval jobs; comparison may fall back, no production rollout integration.
- M7: bounded async trace queue and SQLite dashboard; queue loss possible. No raw messages stored.
- M8: mock order lookup tool refund eligibility agent through shared gateway logic; not separate HTTP service and no actual refund.
- G1: basic team creation/dashboard. G2/G3 and bonuses not implemented. No measured load results claimed.

## AI usage log
ChatGPT generated the initial code, UI, documentation and local mock tests. Operator must review, test real credentials, document modifications and understand code before submission.
