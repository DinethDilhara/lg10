"""Separate synthetic normal workload. Never reads incident fixtures/answer keys."""
import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from .features import utc

def generate(path, seconds=10):
    rng = random.Random(20261125)
    start = datetime(2019, 1, 1, tzinfo=timezone.utc)
    messages = ["Request completed", "Health check passed", "Connection acquired", "Transaction committed"]
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as out:
        for window in range(256):
            count = rng.randint(20, 60)
            transient_errors = rng.choice([0, 0, 0, 1, 2])
            variety = rng.randint(1, 4)
            for i in range(count):
                stamp = start + timedelta(seconds=window * seconds + (i + 0.5) * seconds / count)
                event = {"schema_version":"1.0.0", "event_id":hashlib.sha256(f"normal-v1:{window}:{i}".encode()).hexdigest(),
                         "source_id":"training-normal-v1", "event_time":utc(stamp), "ingested_at":utc(stamp),
                         "host":"training-app", "service":"checkout", "severity":"ERROR" if i < transient_errors else "INFO",
                         "message":"Transient request timeout" if i < transient_errors else messages[i % variety]}
                out.write(json.dumps(event, sort_keys=True) + "\n")
    return {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "windows": 256, "seed":20261125}
