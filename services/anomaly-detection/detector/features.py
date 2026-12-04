"""One feature path shared by offline training and online inference."""
from datetime import datetime, timezone
import math

FEATURES = ["event_count", "error_count", "error_ratio", "unique_message_count"]
TRANSFORM = "log1p-counts-raw-error-ratio-v1"

def timestamp(value):
    if not isinstance(value, str) or not value.endswith("Z"):
        raise ValueError("timestamps must be UTC with Z suffix")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

def utc(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")

def window_start(event, seconds):
    if not isinstance(seconds, int) or not 1 <= seconds <= 300:
        raise ValueError("window seconds must be an integer from 1 to 300")
    epoch = timestamp(event["ingested_at"]).timestamp()
    return datetime.fromtimestamp(math.floor(epoch / seconds) * seconds, timezone.utc)

def summarize(events):
    # Event identity, not message text, determines duplicate delivery.
    unique = {}
    for event in events:
        key = (event["source_id"], event["event_id"])
        if key in unique and unique[key] != event:
            raise ValueError("conflicting duplicate event identity")
        unique[key] = event
    rows = list(unique.values())
    if not rows:
        return None  # Empty windows are not scored as fabricated zero-log alerts.
    if len({e["source_id"] for e in rows}) != 1:
        raise ValueError("a window must contain one source")
    errors = sum(e["severity"] in {"ERROR", "FATAL"} for e in rows)
    times = [timestamp(e["event_time"]) for e in rows]
    return {"event_count": len(rows), "error_count": errors,
            "error_ratio": errors / len(rows),
            "unique_message_count": len({e["message"] for e in rows}),
            "event_time_start": utc(min(times)), "event_time_end": utc(max(times))}

def vector(summary):
    return [math.log1p(summary["event_count"]), math.log1p(summary["error_count"]),
            summary["error_ratio"], math.log1p(summary["unique_message_count"])]
