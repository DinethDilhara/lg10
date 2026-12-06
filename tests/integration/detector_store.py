"""Transactional PostgreSQL test; run before the detector acquires its singleton lock."""
import json
from datetime import datetime, timedelta, timezone
from detector.model import Model
from detector.store import Store, connect

model=Model('/models/detector')
conn=connect()
with conn.transaction(force_rollback=True):
    source='step3-transaction-test'
    conn.execute("INSERT INTO sources(source_id,name,endpoint,index_pattern) VALUES (%s,%s,%s,%s)",
                 (source,source,'http://opensearch:9200','lg-ten-logs-v1'))
    store=Store(conn,model)
    rows=[json.loads(line) for line in open('/fixtures/sustained-outage.jsonl')]
    for i,event in enumerate(rows):
        event.update(schema_version='1.0.0',source_id=source,event_id=f'store-test-{i}',ingested_at='2020-01-01T00:00:01Z')
        assert store.ingest(event)=='inserted'
    assert store.ingest(rows[0])=='duplicate'
    assert store.finalize(datetime(2020,1,1,0,0,20,tzinfo=timezone.utc),35)==0
    assert store.finalize(datetime(2020,1,1,0,1,tzinfo=timezone.utc),35)==1
    assert store.finalize(datetime(2020,1,1,0,1,tzinfo=timezone.utc),35)==0
    alerts=conn.execute("SELECT payload FROM anomalies WHERE source_id=%s",(source,)).fetchall()
    assert len(alerts)==1 and len(alerts[0][0]['log_ids'])==80
    identifier=alerts[0][0]['anomaly_id']
    assert any(item[0]==identifier for item in store.pending())
    assert conn.execute("SELECT published_at FROM detector_outbox WHERE anomaly_id=%s",(identifier,)).fetchone()[0] is None
    late=dict(rows[0],event_id='store-test-late')
    assert store.ingest(late)=='late'
    assert conn.execute("SELECT late FROM detector_events WHERE source_id=%s AND event_id=%s",(source,late['event_id'])).fetchone()[0]
    assert conn.execute("SELECT count(*) FROM anomalies WHERE source_id=%s",(source,)).fetchone()[0]==1
    store.published(identifier)
    assert not any(item[0]==identifier for item in store.pending())
conn.close()
print('PostgreSQL buffering, duplicate, grace, closure, late-event and outbox checks passed; all fixtures rolled back.')
