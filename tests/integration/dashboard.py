"""Smoke-test the Next.js proxy and chart data through real log ingestion."""
import json
import subprocess
import time
import uuid
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]
BASE = "http://127.0.0.1:3000"


def request(path, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    with urlopen(Request(BASE + path, data=body, headers={"Content-Type": "application/json"}), timeout=60) as response:
        return response.read()


def api(path, payload=None):
    return json.loads(request("/api" + path, payload))


def main():
    assert b"Add your centralized logs URL" in request("/")
    source = api("/sources")["items"][0]
    config = {key: source[key] for key in ("source_id", "name", "endpoint", "index_pattern", "credentials_env_ref")}
    assert api("/sources/test", config)["connected"]
    assert api("/sources", config)["source_id"] == source["source_id"]
    assert b"LG1(0)" in request(f'/sources/{source["source_id"]}')

    alerts = api("/anomalies")["items"]
    existing = next(row for row in alerts if row["investigation_id"])
    anomaly_id = existing["anomaly"]["anomaly_id"]
    path = f"/anomalies/{anomaly_id}/investigation"
    first = api(path, {})
    second = api(path, {})
    assert first == second and first["investigation_id"] == existing["investigation_id"]
    investigation_path = f'/investigations/{first["investigation_id"]}'
    assert api(investigation_path)["report"]
    assert api(investigation_path + "/steps")["items"]

    before = api("/logs/metrics?minutes=60")
    token = uuid.uuid4().hex
    fixture = ROOT / "datasets/raw" / f"dashboard-{token}.jsonl"
    fixture.parent.mkdir(parents=True, exist_ok=True)
    fixture.write_text("\n".join(json.dumps({
        "event_time": "2020-01-02T00:00:00Z", "host": "dashboard-smoke", "service": "dashboard-smoke",
        "severity": "INFO", "message": f"Dashboard smoke {token} {i}",
    }) for i in range(3)) + "\n")
    try:
        subprocess.run([
            "docker", "compose", "-f", "compose.simulation.yaml",
            "run", "--rm", "--no-deps", "log-replay", "-dataset", f"/datasets/raw/{fixture.name}",
            "-format", "fixture", "-source-id", source["source_id"], "-rate", "10",
        ], cwd=ROOT, check=True)
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            after = api("/logs/metrics?minutes=60")
            logs = api("/logs?limit=30")["items"]
            matches = sum(token in row["log"]["message"] for row in logs)
            if matches == 3 and after["total"] >= before["total"] + 3:
                assert sum(bucket["count"] for bucket in after["activity"]) == after["total"]
                assert sum(bucket["count"] for bucket in after["severity"]) == after["total"]
                print(json.dumps({"source": source["source_id"], "chart_before": before["total"],
                                  "chart_after": after["total"], "new_logs": matches, "report_and_steps": "verified"}))
                return
            time.sleep(1)
        raise AssertionError("Replayed logs did not appear in the live feed and chart aggregate")
    finally:
        fixture.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
