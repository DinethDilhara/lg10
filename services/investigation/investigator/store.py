import hashlib
from datetime import datetime, timezone
import psycopg
from psycopg.types.json import Jsonb
from .contracts import validate

class Store:
    def __init__(self, connection=None):
        self.db = connection or psycopg.connect('', autocommit=True, connect_timeout=10, options='-c statement_timeout=10000 -c lock_timeout=5000')
        if not self.db.execute('SELECT pg_try_advisory_lock(104000)').fetchone()[0]:
            raise RuntimeError('another_investigator_is_running')

    def enqueue(self, anomaly):
        validate('anomaly', anomaly)
        investigation_id = hashlib.sha256(('investigation-v1:' + anomaly['anomaly_id']).encode()).hexdigest()
        with self.db.transaction():
            row = self.db.execute('SELECT payload FROM anomalies WHERE anomaly_id=%s', (anomaly['anomaly_id'],)).fetchone()
            if not row or row[0] != anomaly:
                raise ValueError('anomaly_does_not_match_detector_record')
            self.db.execute("INSERT INTO investigations (investigation_id,anomaly_id,status) VALUES (%s,%s,'pending') ON CONFLICT (anomaly_id) DO NOTHING", (investigation_id, anomaly['anomaly_id']))
        return investigation_id

    def recover(self):
        # Avoid repeating paid LLM calls after an uncertain crash outcome. Manual retry is explicit.
        rows = self.db.execute("SELECT i.investigation_id,a.payload FROM investigations i JOIN anomalies a USING(anomaly_id) WHERE i.status='running'").fetchall()
        for iid, anomaly in rows:
            latest = {event['agent']: event['status'] for event in self.steps(iid)}
            for agent, status in latest.items():
                if status == 'started':
                    self.event(iid, agent, 'failed', 'Worker interrupted during node execution')
            self.event(iid, 'supervisor', 'failed', 'Worker interrupted; manual retry required')
            report = {'schema_version':'1.0.0','investigation_id':iid,'anomaly_id':anomaly['anomaly_id'],
                      'status':'failed','hypotheses':[],'evidence':[], 'verification':{'status':'failed','checks':[]},
                      'agent_steps':self.steps(iid),'duration_ms':0}
            self.finish(report, {'error':'worker_interrupted', 'duration_unknown':True})

    def next(self, providers):
        with self.db.transaction():
            row = self.db.execute("SELECT i.investigation_id,a.payload,COALESCE(i.metadata->>'provider','gpt') FROM investigations i JOIN anomalies a USING(anomaly_id) WHERE i.status='pending' AND COALESCE(i.metadata->>'provider','gpt')=ANY(%s) ORDER BY i.created_at LIMIT 1 FOR UPDATE OF i", (providers,)).fetchone()
            if row:
                self.db.execute("UPDATE investigations SET status='running',updated_at=now(),attempt_count=attempt_count+1 WHERE investigation_id=%s", (row[0],))
            return row

    def event(self, iid, agent, status, summary):
        with self.db.transaction():
            sequence = self.db.execute('SELECT COALESCE(MAX(sequence),-1)+1 FROM agent_execution_events WHERE investigation_id=%s', (iid,)).fetchone()[0]
            event_id = hashlib.sha256(f'{iid}:{sequence}'.encode()).hexdigest()
            self.db.execute('INSERT INTO agent_execution_events (execution_event_id,investigation_id,sequence,agent,status,occurred_at,summary) VALUES (%s,%s,%s,%s,%s,now(),%s)', (event_id,iid,sequence,agent,status,summary))

    def steps(self, iid):
        rows = self.db.execute('SELECT execution_event_id,sequence,agent,status,occurred_at,summary FROM agent_execution_events WHERE investigation_id=%s ORDER BY sequence', (iid,)).fetchall()
        return [dict(zip(('execution_event_id','sequence','agent','status','occurred_at','summary'), (*r[:4],r[4].astimezone(timezone.utc).isoformat().replace('+00:00','Z'),r[5]))) for r in rows]

    def finish(self, report, metadata):
        validate('investigation', report)
        self.db.execute('UPDATE investigations SET status=%s,report=%s,duration_ms=%s,metadata=metadata || %s,updated_at=now() WHERE investigation_id=%s',
                        (report['status'], Jsonb(report), report['duration_ms'], Jsonb(metadata), report['investigation_id']))

    def retry(self, iid):
        row = self.db.execute("UPDATE investigations SET status='pending',report=NULL,duration_ms=NULL,updated_at=now() WHERE investigation_id=%s AND status IN ('failed','inconclusive') RETURNING investigation_id", (iid,)).fetchone()
        if not row:
            raise ValueError('only_failed_or_inconclusive_investigations_can_be_retried')

    def reject(self, topic, partition, offset, reason):
        self.db.execute('INSERT INTO investigation_rejections (topic,partition_id,offset_id,reason) VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING', (topic,partition,offset,reason))

    def close(self):
        self.db.close()
