"""Real API/connector/PostgreSQL smoke check. No fixtures are inserted.
Reapplies the existing source configuration to exercise live propagation.
"""
import json
import time
import httpx

with httpx.Client(base_url='http://api:8000',timeout=45) as client:
    health=client.get('/health');health.raise_for_status()
    sources=client.get('/sources');sources.raise_for_status()
    source=sources.json()['items'][0]
    config={k:source[k] for k in ('source_id','name','endpoint','index_pattern','credentials_env_ref')}
    tested=client.post('/sources/test',json=config);tested.raise_for_status()
    saved=client.post('/sources',json=config)
    if saved.status_code==409:
        time.sleep(1);saved=client.post('/sources',json=config)
    saved.raise_for_status()
    assert saved.json()['endpoint']==config['endpoint']
    with httpx.Client(base_url='http://connector:8081',timeout=10) as connector:
        applied=connector.get('/configuration');applied.raise_for_status()
        assert applied.json()=={k:v for k,v in config.items() if k!='name'}
    deadline=time.monotonic()+35
    while time.monotonic()<deadline:
        if client.get('/health').status_code==200:break
        time.sleep(1)
    assert client.get('/health').status_code==200
    first=client.get('/logs',params={'limit':2});first.raise_for_status()
    page=first.json();assert page['items']
    ids={e['event_id'] for e in page['items']}
    for e in page['items']:
        assert e['excerpt']==e['log']['message'] and e['source_id']==config['source_id']
    if page['next_cursor']:
        second=client.get('/logs',params={'limit':2,'cursor':page['next_cursor']});second.raise_for_status()
        assert not ids.intersection(e['event_id'] for e in second.json()['items'])
    alerts=client.get('/anomalies');alerts.raise_for_status()
    assert alerts.json()['items'],'Run the Step 3 demo first'
    for item in alerts.json()['items']:
        detail=client.get('/anomalies/'+item['anomaly']['anomaly_id']);detail.raise_for_status()
        assert detail.json()['anomaly']==item['anomaly']
    assert client.get('/anomalies/missing').status_code==404
    assert client.get('/logs',params={'limit':201}).status_code==422
    bad=client.post('/sources/test',json=dict(config,endpoint='http://opensearch:1'))
    assert bad.status_code==502
    secret=client.post('/sources',json=dict(config,password='never-echo-this'))
    assert secret.status_code==422 and 'never-echo-this' not in secret.text
    assert client.get('/openapi.json').json()['info']['title']=='LG Ten API'
    reports=[]
    for item in alerts.json()['items']:
        iid=item['investigation_id']
        if iid:
            report=client.get('/investigations/'+iid);report.raise_for_status()
            steps=client.get('/investigations/'+iid+'/steps');steps.raise_for_status()
            payload=report.json()['report']
            verified=0
            if payload:
                evidence=payload['evidence']
                with httpx.Client(base_url='http://connector:8081',timeout=10) as connector:
                    for start in range(0,len(evidence),100):
                        batch=evidence[start:start+100]
                        records=connector.post('/evidence/ids',json={'ids':list({e['event_id'] for e in batch})})
                        records.raise_for_status()
                        lookup={(e['source_id'],e['index'],e['event_id']):e for e in records.json()['evidence']}
                        for e in batch:
                            actual=lookup[(e['source_id'],e['index'],e['event_id'])]
                            assert e['excerpt']==actual['excerpt'] and e['timestamp']==actual['timestamp']
                            verified+=1
            reports.append({'investigation_id':iid,'status':report.json()['status'],'steps':len(steps.json()['items']),
                            'evidence_records_reverified':verified})
    print(json.dumps({'health':'ok','source_test_save_propagation':'passed','recent_log_pagination':'passed',
                      'real_anomalies':len(alerts.json()['items']),'reports':reports,'validation_and_dependency_errors':'passed'}))
