import hashlib
import json
from pathlib import Path
import joblib
import numpy as np
import sklearn
from sklearn.ensemble import IsolationForest
from .features import FEATURES, TRANSFORM, summarize, vector, window_start
from .contracts import validate

CONFIG = {"n_estimators": 200, "max_samples": 128, "contamination": "auto", "random_state": 42, "n_jobs": 1}

def train(dataset, output, seconds=10):
    raw = Path(dataset).read_bytes()
    groups = {}
    ids = set()
    for line in raw.splitlines():
        event = validate("log", json.loads(line))
        key = (event["source_id"], event["event_id"])
        if key in ids:
            raise ValueError("training file contains duplicate event IDs")
        ids.add(key)
        groups.setdefault((event["source_id"], window_start(event, seconds)), []).append(event)
    if len(groups) < 128:
        raise ValueError("at least 128 independent normal training windows required")
    matrix = np.array([vector(summarize(rows)) for _, rows in sorted(groups.items())])
    estimator = IsolationForest(**CONFIG).fit(matrix)
    scores = -estimator.score_samples(matrix)  # larger = more unusual
    # Threshold is determined ONLY from the declared normal training set.
    threshold = float(np.quantile(scores, 0.99))
    metadata = {"feature_order": FEATURES, "transform": TRANSFORM,
                "window_seconds": seconds, "training_sha256": hashlib.sha256(raw).hexdigest(),
                "training_windows": len(groups), "training_records": len(ids),
                "training_source_ids": sorted({key[0] for key in groups}),
                "sklearn_version": sklearn.__version__, "numpy_version": np.__version__, "config": CONFIG,
                "threshold": threshold, "threshold_rule": "strictly greater than normal-training 99th percentile",
                "score_direction": "negative score_samples; higher is more anomalous",
                "training_score_min": float(scores.min()), "training_score_max": float(scores.max())}
    metadata["model_version"] = "iforest-v1-" + hashlib.sha256(json.dumps(metadata, sort_keys=True).encode()).hexdigest()[:20]
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    joblib.dump({"estimator": estimator, "metadata": metadata}, output / "model.joblib")
    metadata["artifact_sha256"] = hashlib.sha256((output / "model.joblib").read_bytes()).hexdigest()
    (output / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    return metadata

class Model:
    def __init__(self, path):
        path = Path(path)
        metadata = json.loads((path / "metadata.json").read_text())
        if hashlib.sha256((path / "model.joblib").read_bytes()).hexdigest() != metadata["artifact_sha256"]:
            raise ValueError("model artifact checksum mismatch")
        if metadata["sklearn_version"] != sklearn.__version__ or metadata["numpy_version"] != np.__version__:
            raise ValueError("training/inference library version mismatch")
        # Only load locally trained/trusted artifacts; joblib is not a safe untrusted format.
        artifact = joblib.load(path / "model.joblib")
        if artifact["metadata"] != {k:v for k,v in metadata.items() if k != "artifact_sha256"}:
            raise ValueError("model/metadata mismatch")
        if metadata["feature_order"] != FEATURES or metadata["transform"] != TRANSFORM:
            raise ValueError("incompatible feature implementation")
        self.metadata, self.estimator = metadata, artifact["estimator"]

    def score(self, summary):
        score = float(-self.estimator.score_samples([vector(summary)])[0])
        return score, score > self.metadata["threshold"]
