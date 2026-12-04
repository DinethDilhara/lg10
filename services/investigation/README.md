# Step 4 — Evidence-grounded investigation

One Python process consumes `framework.anomalies.v1` and runs a real LangGraph:

```text
supervisor → retrieval → analysis → verification → supervisor
                  ↑                                  │
                  └──── one retry if unsupported ────┘
```

The supervisor is a deterministic bounded routing policy. Retrieval uses an OpenAI
structured search plan and fixed connector HTTP tools. Analysis and verification
are separate OpenAI calls with independent prompts. There is one provider, no
LangSmith account, tracing, API, UI, or LangGraph deployment service. LangGraph's
upstream dependencies include the `langsmith` Python package; tracing is explicitly
disabled. The OpenAI SDK calls the Responses API directly with `store=False`.

## Dashboard provider selection

Choose GPT or Gemini before connecting. New investigations created by the dashboard
use that choice. The worker reads `OPENAI_API_KEY` for GPT and `GEMINI_API_KEY`
for Gemini. `GEMINI_MODEL` defaults to `gemini-3.6-flash`. Restart API and
worker after changing the environment. Existing reports reopen with their original
provider. A single provider handles all nodes of each investigation.

Manual queueing is the default. The Kafka replay instructions below apply when
`INVESTIGATION_AUTO_QUEUE=true` is set, which enables automatic GPT dispatch.

## Start when you have an API key

Add these values to the existing ignored root `.env` (never commit the key):

```dotenv
OPENAI_API_KEY=your-key-here
LLM_MODEL=gpt-6.1-terra
INVESTIGATION_TOKEN_BUDGET=300000
```

From the repository root:

```bash
docker compose --profile investigation config --quiet
docker compose --profile investigation build investigation
docker compose run --rm postgres-migrate
docker compose --profile investigation run --rm investigation check
docker compose --profile investigation up -d investigation
docker compose logs -f investigation
```

The optional `investigation` profile leaves Steps 0–3 usable before you have a key.
`run` requires the key before consuming Kafka or writing investigations. `check`
requires PostgreSQL and connector, but makes no LLM call. No runtime mock/fallback
exists. The model is configurable; account access, output quality and live API
compatibility must be verified after the key is available.

Run the Step 3 demo to generate an alert. Existing retained alerts are consumed
from the beginning by the new `investigation-v1` group. Each schema-valid message
must exactly match its detector-owned PostgreSQL anomaly. The worker durably
inserts a pending investigation before committing Kafka offsets. Malformed or
unmatched messages are durably rejected in `investigation_rejections` using Kafka
coordinates and a generic reason, without saving untrusted message bodies.

## Evidence, verification and bounds

- Only connector `/evidence/ids` and `/evidence/search` are used; no direct
  OpenSearch or arbitrary queries. Queries use **original event times**, not replay
  window times. Maximum context: 300 seconds before and 60 seconds after; reject
  spans exceeding 24 hours. Filters must be observed host/service values.
- Up to 100 anomaly IDs (spread over larger windows) plus 100 search records.
  Validate log schemas, source, timestamps, IDs and exact messages. Conflicting
  identities fail. Stable evidence IDs hash source/index/event ID.
- Prompt evidence is capped at 100 records / 24,000 serialized characters;
  prioritize error records then event order. Exclude messages over 2,000 characters
  and likely credential-bearing records. Report exclusions and truncation in steps.
  The credential heuristic is not comprehensive DLP; use approved sanitized logs
  with this cloud provider. Log attributes are not included in LLM prompts.
- Structured hypotheses cite evidence IDs and copy exact full excerpts. Code
  checks both. A separate verifier assesses semantic support, alternatives and
  causal overstatement. Both must pass. Rejected claims never enter final
  hypotheses. One failed verification permits broader retrieval, then returns
  `inconclusive`. Valid citations **do not prove causality**.
- At most six LLM requests, 2,000 output tokens each, 35-second SDK timeout,
  10-second connector timeout, 2 MB HTTP response cap, 120-second graph deadline.
  No SDK retries. Conservative byte-based input/schema reservations plus output
  allowances enforce the configured local budget before each call; this is not an
  exact provider billing estimate. Actual reported input/output tokens are saved.
- Logs are explicitly untrusted data in every system prompt. No shell/code tools,
  credentials, arbitrary URLs, or model-provided instructions are executed. Only
  concise conclusions are persisted, never private reasoning or full prompts.

## Persistence and failures

Migration `003_investigation.sql` adds attempt counts, metadata and rejection
records. Investigation IDs are deterministic per anomaly; the anomaly ID is unique
in PostgreSQL. Agent start/end/failure events are persisted immediately with
monotonic sequences. Terminal reports validate against the shared contract.
Provider failures, refusals, invalid structured output, timeouts and budget limits
produce failed reports; sensitive exception details are omitted.

A PostgreSQL advisory lock enforces a single local worker. A crashed worker's
running investigations are marked failed on restart rather than silently repeating
paid requests. Pending jobs resume. If the database itself is unavailable, the
worker exits; recovery occurs on the next startup. This is not exactly-once LLM
execution. Interrupted duration is recorded as unknown in metadata with a zero
placeholder in the contract. Stop waits up to 130 seconds for the current bounded
investigation. To explicitly retry a failed/inconclusive investigation:

```bash
docker compose stop investigation
docker compose run --rm investigation retry --id INVESTIGATION_ID
docker compose up -d investigation
```

Completed investigations cannot be overwritten by retry. Attempt count and prior
execution events remain; a manual retry has a new per-attempt LLM budget.

Inspect reports without Step 5 API/UI (uses the container's configured DB user):

```bash
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT investigation_id,status,duration_ms,metadata FROM investigations ORDER BY created_at DESC LIMIT 10"'
```

## Tests

```bash
UV_CACHE_DIR=/tmp/lgten-uv-cache uv sync --frozen --project services/investigation
UV_CACHE_DIR=/tmp/lgten-uv-cache uv run --frozen --project services/investigation pytest services/investigation/tests -q
# Requires a real Step 3 alert; no LLM calls, test writes roll back:
docker compose run --rm -T --no-deps --entrypoint python investigation - < services/investigation/tests/integration_check.py
```

Unit tests use explicitly scripted LLM responses and HTTP transports only in tests.
The integration check uses actual Kafka, PostgreSQL and connector/OpenSearch evidence.
Neither is a live OpenAI investigation or research validation. See
[Step 4 validation](../../tests/STEP4.md) for observed results and the pending live
acceptance check. Step 5 API and Step 6 dashboard integration remain separate.
