from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime,timezone,timedelta
import json
from pathlib import Path
import pytest
import psycopg
from fastapi.testclient import TestClient
from api.main import create_app,decode_cursor,encode_cursor
from api.connector import ConnectorError

ROOT=Path(__file__).resolve().parents[3]
STAMP=datetime(2026,11,25,tzinfo=timezone.utc)
SOURCE={'source_id':'demo','name':'Demo','endpoint':'http://opensearch:9200','index_pattern':'lg-ten-logs-v1','credentials_env_ref':None}
ANOMALY=json.loads((ROOT/'packages/contracts/examples/anomaly.json').read_text())
REPORT=json.loads((ROOT/'packages/contracts/examples/investigation.json').read_text())

class FakeStore:
    def __init__(self):
        self.rows=[dict(SOURCE,enabled=True,status='connected',last_error=None,created_at=STAMP,updated_at=STAMP)]
        self.alerts=[{'anomaly':dict(ANOMALY,anomaly_id=f'alert-{i}'),'created_at':STAMP-timedelta(seconds=i),
                      'investigation_id':'inv-1','investigation_status':'completed'} for i in range(3)]
        self.report={'investigation_id':'inv-1','anomaly_id':ANOMALY['anomaly_id'],'status':'completed','report':REPORT,
                     'duration_ms':10,'attempt_count':1,'created_at':STAMP,'updated_at':STAMP}
        self.offline=False
    def healthy(self):
        if self.offline:raise psycopg.OperationalError('SECRET_INTERNAL_DSN')
    def sources(self):return deepcopy(self.rows)
    @contextmanager
    def configuration_lock(self):yield self
    def save_source(self,db,config):self.rows[0].update(config.model_dump());self.rows[0]['status']='untested'
    def source_status(self,db,source_id,error=None):self.rows[0].update(status='error' if error else 'connected',last_error=error)
    def anomalies(self,limit,cursor,source_id):
        return [r for r in self.alerts if cursor is None or (r['created_at'],r['anomaly']['anomaly_id'])<cursor][:limit+1]
    def anomaly(self,identifier):return next((r for r in self.alerts if r['anomaly']['anomaly_id']==identifier),None)
    def investigation(self,identifier):return deepcopy(self.report) if identifier=='inv-1' else None
    def steps(self,identifier,after,limit):return [e for e in REPORT['agent_steps'] if e['sequence']>after][:limit+1]

class FakeConnector:
    def __init__(self):self.current={k:v for k,v in SOURCE.items() if k!='name'};self.fail=False;self.apply_fail=False;self.calls=[]
    def close(self):pass
    def request(self,method,path,**kwargs):
        self.calls.append((method,path,kwargs))
        if self.fail or (self.apply_fail and method=='PUT'):raise ConnectorError()
        if path=='/health':return {'healthy':True}
        if path=='/configuration/test':return {'connected':True}
        if path=='/configuration':
            if method=='PUT':self.current=kwargs['json']
            return self.current
        if path=='/logs':return {'items':[],'next_cursor':None}

@pytest.fixture
def setup():
    store,connector=FakeStore(),FakeConnector()
    with TestClient(create_app(store,connector)) as client:yield client,store,connector

def test_source_test_does_not_mutate_and_save_applies(setup):
    client,store,c=setup
    config=dict(SOURCE,index_pattern='other-logs')
    assert client.post('/sources/test',json=config).status_code==200
    assert store.rows[0]['index_pattern']==SOURCE['index_pattern']
    response=client.post('/sources',json=config)
    assert response.status_code==200,response.text
    assert c.current['index_pattern']=='other-logs'
    assert store.rows[0]['index_pattern']=='other-logs'
    assert client.get('/sources').json()['items'][0]['status']=='connected'

def test_failed_apply_retains_desired_configuration(setup):
    client,store,c=setup;c.apply_fail=True
    response=client.post('/sources',json=dict(SOURCE,index_pattern='other-logs'))
    assert response.status_code==502
    assert store.rows[0]['index_pattern']=='other-logs' and store.rows[0]['status']=='error'

@pytest.mark.parametrize('body',[dict(SOURCE,password='do-not-echo'),dict(SOURCE,endpoint='http://user:do-not-echo@localhost'),dict(SOURCE,credentials_env_ref='OPENAI_API_KEY')])
def test_rejects_secrets_and_unknown_fields(setup,body):
    client,_,_=setup
    response=client.post('/sources',json=body)
    assert response.status_code==422
    assert 'do-not-echo' not in response.text

def test_single_source_and_validation(setup):
    c,_,_=setup
    assert c.post('/sources',json=dict(SOURCE,source_id='other')).status_code==409
    assert c.get('/logs?limit=201').status_code==422
    assert c.get('/anomalies?cursor=bad').status_code==400
    assert c.get('/investigations/inv-1/steps?after=-2').status_code==422
    assert c.post('/sources',content='x'*8193,headers={'content-type':'application/json'}).status_code==413

def test_anomaly_pages_are_stable_and_details_real(setup):
    c,store,_=setup
    first=c.get('/anomalies?limit=1').json()
    second=c.get('/anomalies',params={'limit':1,'cursor':first['next_cursor']}).json()
    assert first['items'][0]['anomaly']['anomaly_id']=='alert-0'
    assert second['items'][0]['anomaly']['anomaly_id']=='alert-1'
    assert c.get('/anomalies/alert-0').json()['anomaly']==store.alerts[0]['anomaly']
    assert c.get('/anomalies/missing').status_code==404
    assert c.get('/anomalies',params={'cursor':first['next_cursor'],'source_id':'other'}).status_code==400

def test_reports_steps_and_pending_state(setup):
    c,store,_=setup
    response=c.get('/investigations/inv-1')
    assert response.status_code==200,response.text
    assert response.json()['report']==REPORT
    steps=c.get('/investigations/inv-1/steps').json()
    assert steps['items']==REPORT['agent_steps']
    store.report.update(status='running',report=None,duration_ms=None)
    assert c.get('/investigations/inv-1').json()['report'] is None
    assert c.get('/investigations/missing/steps').status_code==404

def test_health_errors_and_cors(setup):
    c,store,connector=setup
    assert c.get('/health').status_code==200
    store.offline=True;connector.fail=True
    response=c.get('/health')
    assert response.status_code==503 and 'SECRET_INTERNAL_DSN' not in response.text
    assert c.get('/logs').status_code==502
    response=c.options('/sources',headers={'origin':'http://localhost:3000','access-control-request-method':'POST'})
    assert response.headers['access-control-allow-origin']=='http://localhost:3000'
    assert c.post('/sources',json=SOURCE,headers={'origin':'http://untrusted.invalid'}).status_code==403

def test_openapi_and_invalid_stored_contract(setup):
    c,store,_=setup
    spec=c.get('/openapi.json').json()
    assert '/sources/test' in spec['paths'] and '/investigations/{identifier}/steps' in spec['paths']
    store.alerts[0]['anomaly']['score']='invalid'
    assert c.get('/anomalies/alert-0').status_code==502


def test_provider_selection_and_existing_report_conflict(setup, monkeypatch):
    client, store, _ = setup
    calls = []

    def ensure(identifier, provider, allow_create):
        calls.append((identifier, provider, allow_create))
        if allow_create or identifier == 'alert-0':
            actual = 'gpt' if identifier == 'alert-0' else provider
            return {'investigation_id': 'inv-1', 'status': 'pending', 'provider': actual}
        return None

    store.ensure_investigation = ensure
    monkeypatch.delenv('GEMINI_ENABLED', raising=False)
    assert client.post('/anomalies/alert-1/investigation', json={'provider': 'gemini'}).status_code == 503
    monkeypatch.setenv('GEMINI_ENABLED', 'true')
    assert client.post('/anomalies/alert-1/investigation', json={'provider': 'gemini'}).status_code == 200
    assert calls[-1] == ('alert-1', 'gemini', True)
    assert client.post('/anomalies/alert-0/investigation', json={'provider': 'gemini'}).status_code == 409
    assert client.post('/anomalies/alert-0/investigation', json={}).status_code == 200


def test_local_demo_origin_maps_to_container_gateway_only_on_configured_port(monkeypatch):
    from api.models import SourceConfig

    monkeypatch.setenv('LOCAL_OPENSEARCH_PORT', '9200')
    config = {'source_id': 'demo', 'name': 'Demo', 'index_pattern': 'lg-ten-logs-v1'}
    assert SourceConfig(**config, endpoint='http://localhost:9200').endpoint == 'http://host.docker.internal:9200'
    assert SourceConfig(**config, endpoint='http://127.0.0.1:9200').endpoint == 'http://host.docker.internal:9200'
    assert SourceConfig(**config, endpoint='http://localhost:9201').endpoint == 'http://localhost:9201'
