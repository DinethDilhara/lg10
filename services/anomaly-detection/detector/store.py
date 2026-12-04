import hashlib
import logging
import os
from datetime import timedelta
import psycopg
from psycopg.types.json import Jsonb
from .contracts import validate
from .features import summarize, utc, window_start

LOG = logging.getLogger(__name__)

def connect():
    return psycopg.connect(host=os.environ.get("PGHOST", "postgres"), port=os.environ.get("PGPORT", "5432"),
                          dbname=os.environ.get("PGDATABASE", "lgten"), user=os.environ.get("PGUSER", "lgten"),
                          password=os.environ["PGPASSWORD"], connect_timeout=10, autocommit=True)

def anomaly_event(model, source, start, summary, rows, score):
    version = model.metadata["model_version"]
    identifier = hashlib.sha256(f"{source}\0{utc(start)}\0{version}".encode()).hexdigest()
    return validate("anomaly", {"schema_version":"1.0.0", "anomaly_id":identifier, "source_id":source,
        "window_start":utc(start), "window_end":utc(start + timedelta(seconds=model.metadata["window_seconds"])),
        "score":score, "model_version":version, "feature_summary":summary,
        "log_ids":sorted({event["event_id"] for event in rows})})

class Store:
    def __init__(self, conn, model):
        self.conn, self.model = conn, model
        self.version = model.metadata["model_version"]
        self.seconds = model.metadata["window_seconds"]
        # Single local detector process: avoid races between ingestion and closure.
        if not conn.execute("SELECT pg_try_advisory_lock(103000)").fetchone()[0]:
            raise RuntimeError("another detector owns the database lock")
        conn.execute("INSERT INTO detector_models(model_version,metadata) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                     (self.version, Jsonb(model.metadata)))
        if conn.execute("SELECT metadata FROM detector_models WHERE model_version=%s", (self.version,)).fetchone()[0] != model.metadata:
            raise ValueError("stored model metadata mismatch")

    def ingest(self, event):
        validate("log", event)
        if event["source_id"] in self.model.metadata["training_source_ids"]:
            raise ValueError("refusing training-source events in live inference")
        start = window_start(event, self.seconds)
        with self.conn.transaction():
            previous = self.conn.execute("SELECT payload FROM detector_events WHERE model_version=%s AND source_id=%s AND event_id=%s",
                                         (self.version, event["source_id"], event["event_id"])).fetchone()
            if previous:
                if previous[0] != event:
                    raise ValueError("conflicting duplicate event ID")
                return "duplicate"
            late = bool(self.conn.execute("SELECT 1 FROM detector_windows WHERE model_version=%s AND source_id=%s AND window_start=%s",
                                          (self.version, event["source_id"], start)).fetchone())
            self.conn.execute("INSERT INTO detector_events(model_version,source_id,event_id,window_start,payload,late) VALUES (%s,%s,%s,%s,%s,%s)",
                              (self.version, event["source_id"], event["event_id"], start, Jsonb(event), late))
        if late:
            LOG.warning("late event retained without revising finalized window source=%s id=%s", event["source_id"], event["event_id"])
        return "late" if late else "inserted"

    def finalize(self, now, grace):
        cutoff = now - timedelta(seconds=self.seconds + grace)
        candidates = self.conn.execute("""SELECT DISTINCT e.source_id,e.window_start FROM detector_events e
            WHERE e.model_version=%s AND e.window_start <= %s AND NOT e.late
            AND NOT EXISTS (SELECT 1 FROM detector_windows w WHERE w.model_version=e.model_version
              AND w.source_id=e.source_id AND w.window_start=e.window_start)
            ORDER BY e.window_start,e.source_id LIMIT 100""", (self.version, cutoff)).fetchall()
        for source, start in candidates:
            with self.conn.transaction():
                rows = [r[0] for r in self.conn.execute("SELECT payload FROM detector_events WHERE model_version=%s AND source_id=%s AND window_start=%s AND NOT late ORDER BY event_id LIMIT 10001",
                        (self.version, source, start)).fetchall()]
                if len(rows) > 10000:
                    raise ValueError("window exceeds 10000-log demo capacity; reduce replay rate")
                summary = summarize(rows)
                if summary is None:
                    continue
                score, anomalous = self.model.score(summary)
                event = anomaly_event(self.model, source, start, summary, rows, score)
                self.conn.execute("""INSERT INTO detector_windows(model_version,source_id,window_start,window_end,score,threshold,is_anomaly,feature_summary,log_ids)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (self.version, source, start, start + timedelta(seconds=self.seconds), score,
                     self.model.metadata["threshold"], anomalous, Jsonb(summary), Jsonb(event["log_ids"])))
                if anomalous:
                    self.conn.execute("""INSERT INTO anomalies(anomaly_id,source_id,window_start,window_end,score,model_version,payload)
                        VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (event["anomaly_id"], source, start, start+timedelta(seconds=self.seconds), score, self.version, Jsonb(event)))
                    self.conn.execute("INSERT INTO detector_outbox(anomaly_id,payload) VALUES (%s,%s) ON CONFLICT DO NOTHING", (event["anomaly_id"], Jsonb(event)))
            LOG.info("scored source=%s start=%s count=%s score=%.6f threshold=%.6f anomaly=%s", source, utc(start),len(rows),score,self.model.metadata["threshold"],anomalous)
        return len(candidates)

    def pending(self):
        return self.conn.execute("SELECT anomaly_id,payload FROM detector_outbox WHERE published_at IS NULL ORDER BY anomaly_id LIMIT 100").fetchall()

    def published(self, identifier):
        self.conn.execute("UPDATE detector_outbox SET published_at=now() WHERE anomaly_id=%s", (identifier,))
