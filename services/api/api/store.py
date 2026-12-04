import hashlib
from contextlib import contextmanager
import psycopg
from psycopg.rows import dict_row

SOURCE_COLUMNS='source_id,name,endpoint,index_pattern,credentials_env_ref,enabled,status,last_error,created_at,updated_at'

class Store:
    @contextmanager
    def connection(self):
        with psycopg.connect('',autocommit=True,connect_timeout=5,row_factory=dict_row,
                             options='-c statement_timeout=5000 -c lock_timeout=3000') as db:
            yield db

    def healthy(self):
        with self.connection() as db:
            db.execute('SELECT attempt_count,metadata FROM investigations LIMIT 0')

    def sources(self):
        with self.connection() as db:
            return db.execute(f'SELECT {SOURCE_COLUMNS} FROM sources ORDER BY created_at LIMIT 2').fetchall()

    @contextmanager
    def configuration_lock(self):
        with self.connection() as db:
            acquired=db.execute('SELECT pg_try_advisory_lock(105000) AS acquired').fetchone()['acquired']
            if not acquired: raise ConfigurationBusy()
            yield db

    def save_source(self,db,config):
        db.execute("""INSERT INTO sources (source_id,name,endpoint,index_pattern,credentials_env_ref)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT(source_id) DO UPDATE SET
            name=EXCLUDED.name,endpoint=EXCLUDED.endpoint,index_pattern=EXCLUDED.index_pattern,
            credentials_env_ref=EXCLUDED.credentials_env_ref,enabled=true,status='untested',last_error=NULL,updated_at=now()""",
            (config.source_id,config.name,config.endpoint,config.index_pattern,config.credentials_env_ref))

    def source_status(self,db,source_id,error=None):
        db.execute('UPDATE sources SET status=%s,last_error=%s,updated_at=now() WHERE source_id=%s',
                   ('error' if error else 'connected',error,source_id))

    def anomalies(self,limit,cursor,source_id):
        clauses=[]; params=[]
        if cursor:
            clauses.append('(a.created_at,a.anomaly_id)<(%s,%s)');params.extend(cursor)
        if source_id:
            clauses.append('a.source_id=%s');params.append(source_id)
        where=' WHERE '+' AND '.join(clauses) if clauses else ''
        with self.connection() as db:
            return db.execute('''SELECT a.payload AS anomaly,a.created_at,i.investigation_id,
                i.status AS investigation_status FROM anomalies a LEFT JOIN investigations i USING(anomaly_id)'''
                +where+' ORDER BY a.created_at DESC,a.anomaly_id DESC LIMIT %s', (*params,limit+1)).fetchall()

    def anomaly(self,identifier):
        with self.connection() as db:
            return db.execute('''SELECT a.payload AS anomaly,a.created_at,i.investigation_id,
                i.status AS investigation_status FROM anomalies a LEFT JOIN investigations i USING(anomaly_id)
                WHERE a.anomaly_id=%s''',(identifier,)).fetchone()

    def ensure_investigation(self, identifier, provider, allow_create):
        investigation_id = hashlib.sha256(('investigation-v1:' + identifier).encode()).hexdigest()
        with self.connection() as db, db.transaction():
            if allow_create:
                db.execute("""INSERT INTO investigations (investigation_id,anomaly_id,status,metadata)
                    SELECT %s,anomaly_id,'pending',jsonb_build_object('provider',%s::text)
                    FROM anomalies WHERE anomaly_id=%s ON CONFLICT (anomaly_id) DO NOTHING""",
                    (investigation_id,provider,identifier))
            return db.execute("""SELECT investigation_id,status,COALESCE(metadata->>'provider','gpt') AS provider
                FROM investigations WHERE anomaly_id=%s""", (identifier,)).fetchone()

    def investigation(self,identifier):
        with self.connection() as db:
            return db.execute('''SELECT investigation_id,anomaly_id,status,report,duration_ms,attempt_count,
                created_at,updated_at FROM investigations WHERE investigation_id=%s''',(identifier,)).fetchone()

    def steps(self,identifier,after,limit):
        with self.connection() as db:
            return db.execute('''SELECT execution_event_id,sequence,agent,status,occurred_at,summary
                FROM agent_execution_events WHERE investigation_id=%s AND sequence>%s ORDER BY sequence LIMIT %s''',
                (identifier,after,limit+1)).fetchall()

class ConfigurationBusy(Exception): pass
