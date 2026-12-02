# Datasets

No large dataset is needed for the Step 1–2 demo. The tracked, synthetic
`fixtures/controlled-incident.jsonl` contains 48 records: normal checkout traffic,
a database listener failure, downstream connection failures, and recovery.
The answer key is in `research/evaluation/controlled-incident-answer.json`, outside
all ingestion mounts. This fixture is not a research training/test split.

A real 2,000-line [Loghub BGL sample](https://github.com/logpai/loghub/tree/master/BGL)
is downloaded locally to `raw/bgl/BGL_2k.log` (ignored by Git). Re-download and
verify its recorded SHA-256 with:

```bash
bash scripts/download-bgl-sample.sh
```

The manifest is `bgl-sample.manifest.json`. Upstream provides these logs for
research/academic work; credit [Loghub](https://github.com/logpai/loghub) and its
paper when using the data. The small sample is for parser/transport checks, not
representative detection evaluation.

For the full BGL dataset, follow the BGL download link in the
[upstream dataset table](https://github.com/logpai/loghub#logs-currently-available).
Extract the log to `datasets/raw/bgl/BGL.log`, then pass that path to replay.
The full dataset is optional and was not downloaded by this setup.

BGL's first token is a ground-truth label. Replay writes it only to the explicit
`-labels` JSONL destination, keyed by stable event ID. Use `datasets/labels/` on
the host (`/evaluation` in Compose). Labels must not be under the tailed `/logs`
directory. Raw datasets and label files are ignored; only fixtures and manifests
are tracked. BGL anomaly labels do not establish root causes.

Replay uses the BGL epoch field as UTC event time. The timezone-less printed
wall-clock field is preserved as `attributes.original_timestamp`; it is not
silently interpreted as UTC. `ingested_at` is replay start plus the scheduled
record offset. IDs hash source ID, full-file SHA-256, and 1-based line number.
Changing the dataset bytes or source ID intentionally creates new IDs.

## Step 3 inputs

`fixtures/sustained-outage.jsonl` contains 80 synthetic records, with more
repeated downstream failures than the original 48-record incident. Its separate
answer key is under `research/evaluation/`. It was added after the original
short incident scored below the fixed normal-training threshold; this is a
demonstration, not an independent test-set evaluation.

The detector's deterministic normal-data generator writes
`raw/training/normal-v1.jsonl` (256 windows, 10,300 records). It never reads either
incident fixture or an answer key. The full BGL sample is not used for this model.
