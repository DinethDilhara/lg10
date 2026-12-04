"""Real PostgreSQL + connector check; no LLM calls and all test writes roll back.
Run through the investigation image, with this file passed on standard input.
"""
import asyncio
import copy
import json
import os
import uuid
import time
from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
from investigator.store import Store
from investigator.evidence import Connector, collect
from investigator.models import SearchPlan

class RollbackTest(Exception): pass

async def main():
    store = Store()
    connector = Connector(os.getenv('CONNECTOR_URL','http://connector:8081'))
    try:
        row = store.db.execute('SELECT payload FROM anomalies ORDER BY created_at DESC LIMIT 1').fetchone()
        if not row: raise RuntimeError('Run Step 3 demo to produce a real anomaly first')
        anomaly = row[0]
        consumer = Consumer({'bootstrap.servers':os.getenv('KAFKA_BROKERS','kafka:9092'),
                             'group.id':'investigation-integration-'+uuid.uuid4().hex,
                             'enable.auto.commit':False,'enable.auto.offset.store':False})
        found = False
        try:
            consumer.assign([TopicPartition('framework.anomalies.v1',0,OFFSET_BEGINNING)])
            deadline=time.monotonic()+15
            while time.monotonic()<deadline:
                message=consumer.poll(1)
                if message is not None and not message.error() and json.loads(message.value())==anomaly:
                    found=True
                    break
            assert found, 'Latest stored anomaly was not found in retained Kafka partition 0'
        finally:
            consumer.close()
        rows = await connector.ids(anomaly['log_ids'][:100])
        evidence, excluded = collect(rows, anomaly['source_id'])
        assert evidence
        context, truncated = await connector.search(anomaly,SearchPlan(lookback_seconds=60,forward_seconds=10,host=None,service=None),rows,0)
        assert context
        try:
            with store.db.transaction():
                test = copy.deepcopy(anomaly); test['anomaly_id']='integration-'+uuid.uuid4().hex
                from psycopg.types.json import Jsonb
                store.db.execute('INSERT INTO anomalies (anomaly_id,source_id,window_start,window_end,score,model_version,payload) VALUES (%s,%s,%s,%s,%s,%s,%s)',
                    (test['anomaly_id'],test['source_id'],test['window_start'],test['window_end'],test['score'],test['model_version'],Jsonb(test)))
                iid=store.enqueue(test)
                assert store.enqueue(test)==iid
                assert store.db.execute('SELECT COUNT(*) FROM investigations WHERE anomaly_id=%s',(test['anomaly_id'],)).fetchone()[0]==1
                store.event(iid,'supervisor','started','Integration check')
                store.event(iid,'supervisor','completed','Integration check complete')
                assert [e['sequence'] for e in store.steps(iid)]==[0,1]
                report={'schema_version':'1.0.0','investigation_id':iid,'anomaly_id':test['anomaly_id'], 'status':'inconclusive',
                        'hypotheses':[],'evidence':evidence,'verification':{'status':'inconclusive','checks':[]},'agent_steps':store.steps(iid),'duration_ms':0}
                store.finish(report,{'test_only':True})
                assert store.db.execute('SELECT report FROM investigations WHERE investigation_id=%s',(iid,)).fetchone()[0]==report
                store.retry(iid)
                assert store.db.execute('SELECT status FROM investigations WHERE investigation_id=%s',(iid,)).fetchone()[0]=='pending'
                store.db.execute("UPDATE investigations SET status='running' WHERE investigation_id=%s",(iid,))
                store.recover()
                assert store.db.execute('SELECT status FROM investigations WHERE investigation_id=%s',(iid,)).fetchone()[0]=='failed'
                raise RollbackTest()
        except RollbackTest: pass
        assert not store.db.execute('SELECT 1 FROM anomalies WHERE anomaly_id=%s',(test['anomaly_id'],)).fetchone()
        print(json.dumps({'postgres_idempotency_events_reports_recovery':'passed','real_kafka_alert':'matched','real_id_evidence':len(rows),
                          'usable_prompt_evidence':len(evidence),'real_search_evidence':len(context),'search_truncated':truncated,
                          'test_writes':'rolled_back','llm_calls':0}))
    finally:
        store.close(); await connector.close()

asyncio.run(main())
