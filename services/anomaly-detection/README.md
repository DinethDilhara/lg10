# Step 3: anomaly detection

Python 3.12, uv, scikit-learn Isolation Forest, Kafka and PostgreSQL. This service
consumes only `framework.logs.v1`; it never reads simulation topics or queries
OpenSearch. Investigation evidence retrieval remains the connector's job.

## Start and train

From the repository root, with `.env` configured:

```bash
bash scripts/start-pipeline.sh   # Steps 0–2, including the optional demo source
bash scripts/start-detector.sh   # migrations, explicit source registration, training if absent, inference
python3 tests/integration/detector.py
```

For an already configured external source, use the core infrastructure and
connector instead of `start-pipeline.sh`. `register-source.sh` is an explicit
local administrative bootstrap until Step 5 implements API-owned configuration;
the detector itself never creates source configurations. Unknown sources fail
the foreign key check without committing input offsets.

To deliberately retrain, stop the detector first:

```bash
docker compose stop anomaly-detection
bash scripts/train-detector.sh
docker compose up -d --wait anomaly-detection
```

The training script uses the same pinned Docker environment as inference. It
creates `datasets/raw/training/normal-v1.jsonl` and writes `models/detector/`.
Both are ignored by Git. No training runs automatically inside the live consumer.
Do not replace artifacts while the consumer is running. A changed model gets a
new model version and default consumer group; retained Kafka history can be
rescored under that version. Do not override the consumer group across model
changes unless deliberately controlling its starting offsets.

Host development:

```bash
uv sync --project services/anomaly-detection --frozen
uv run --project services/anomaly-detection --frozen pytest services/anomaly-detection/tests -q
# From services/anomaly-detection:
uv run python -m detector generate-normal --output ../../datasets/raw/training/normal-v1.jsonl
uv run python -m detector train --dataset ../../datasets/raw/training/normal-v1.jsonl --output ../../models/detector
```

Train accepts `--window-seconds` (integer 1–300, default 10). The fitted model's
metadata fixes the window size for inference; a runtime cannot silently use a
different size. Use a separate artifact directory/version when changing it.
Only load trusted local joblib artifacts. Loading verifies their SHA-256,
feature metadata and installed NumPy/scikit-learn versions.

## Training and features

`detector/training_data.py` generates 256 distinct synthetic normal windows,
10,300 records with seed 20261125. Counts vary from 20–60; normal workload includes
0–2 transient errors per window, and several message types. This is an explicit
controlled normal baseline, **not a representative production/BGL training set**.
The generator does not read any incident fixture, answer key or BGL labels.
The live consumer rejects the training source ID. External training inputs must
already be a separately selected normal subset; the trainer validates shape and
duplicates but cannot infer ground truth for an arbitrary input file.

Feature order is fixed in one shared implementation:

1. `event_count` → `log1p`
2. `error_count` (`ERROR` or `FATAL`) → `log1p`
3. `error_ratio` → unchanged
4. `unique_message_count` (exact strings) → `log1p`

IDs, timestamps, source/host names, attributes, labels and answer keys are not
model features. Summary payloads retain original event-time bounds for evidence
queries. No log-template miner is implied by the exact-message count.

Isolation Forest uses 200 trees, max_samples=128, random_state=42 and n_jobs=1.
The reported score is **negative `score_samples`**, so larger means more unusual.
An alert requires score **strictly greater** than the 99th percentile of the
normal training scores. The threshold is persisted, not tuned from demo outcomes.
Training configuration, data checksum, versions and scores are recorded in
`metadata.json` and `detector_models`; the experiment declaration is
`research/experiments/detector-demo.json`.

## Window and delivery semantics

Windows are UTC epoch-aligned `[start, end)` intervals of ingestion/replay time,
grouped by source. The default 35-second allowed lateness follows the connector's
30-second overlap. Configure `ALLOWED_LATENESS_SECONDS` to account for source
refresh and transport delay. Closure occurs after `window_end + grace` and only
when the detector has consumed its currently assigned Kafka backlog. This is
bounded wall-clock lateness, not a distributed upstream watermark: a delayed
upstream record can still arrive after closure.

- Input contracts are checked before writes. PostgreSQL buffers each event before
  the Kafka input offset is synchronously committed. A crash before commit
  causes redelivery, which is deduplicated by model/source/event ID.
- Empty windows are skipped (no invented zero-log alert). No-traffic detection is
  not part of this model. A nonempty window is scored once per model version.
- Final scores, feature summaries and log IDs are stored for normal and anomalous
  windows. Alerts and an outbox entry are inserted in the same transaction.
- The outbox is marked published only after Kafka acknowledges the anomaly. A
  crash between broker acknowledgement and the database update can publish the
  same stable anomaly ID again; downstream consumers must deduplicate it.
- A new event arriving after closure is retained with `late=true` and logged;
  finalized alerts are not revised. Conflicting payloads for one ID fail loudly.
- The single detector holds a PostgreSQL advisory lock. No multi-replica design
  is claimed. A window exceeding 10,000 logs fails explicitly rather than
  truncating references. Event/window retention cleanup is deferred.

The healthcheck measures recent successful worker progress, not model accuracy.
Errors stop the process and are visible in container logs; Compose retries it.

## Inspect results

```bash
docker compose logs --tail=50 anomaly-detection
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT source_id,window_start,score,threshold,is_anomaly FROM detector_windows ORDER BY scored_at DESC LIMIT 10;"'
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT anomaly_id,score,model_version FROM anomalies ORDER BY created_at DESC LIMIT 10;"'
```

The end-to-end smoke test creates fresh ignored replay files, verifies normal
and incident windows, compares alert references with real indexed documents,
reads the actual anomaly Kafka message, injects a duplicate framework event and
checks restart behavior. Test data stays in local volumes. The separate
`detector_store.py` test runs before the worker starts, with its fixture writes
rolled back. See `tests/STEP3.md` for the executed results and scope limits.
