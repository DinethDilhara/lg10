"""Real Step 2 smoke: evidence, Kafka payloads, polling/restart dedup, late arrivals."""
import datetime,hashlib,json,subprocess,time,urllib.request,urllib.error,uuid
from pathlib import Path
from ingestion import ROOT,command,request,wait

def framework(*args):
    import subprocess
    return subprocess.check_output(["docker", "compose", *args], cwd=ROOT, text=True)

def api(path,body=None):
    req=urllib.request.Request('http://localhost:8081'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=10) as res:return json.load(res)
def healthy():
    try:return api('/health')['healthy']
    except (urllib.error.URLError,ConnectionError):return False
def offset():
    out=framework('exec','-T','kafka','/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','kafka:9092','--topic','framework.logs.v1')
    return sum(int(line.rsplit(':',1)[1]) for line in out.splitlines() if line.startswith('framework.logs.v1:'))
def run():
    wait(healthy)
    assert api('/connection/test',{})['connected']
    evidence=api('/evidence/search?start=2020-01-01T00:00:00Z&end=2020-01-01T00:00:47Z&service=database')['evidence']
    assert len(evidence)==2
    for item in evidence:
        indexed=request('/lg-ten-logs-v1/_doc/'+item['event_id'])['_source']
        assert item['excerpt']==indexed['message'] and item['timestamp']==indexed['event_time']
        assert item['index']=='lg-ten-logs-v1' and item['source_id']=='demo'
    ids=[x['event_id'] for x in evidence]
    result=api('/evidence/ids',{'ids':ids+['missing-id']})
    assert len(result['evidence'])==2 and result['missing_ids']==['missing-id']
    for path in ['/evidence/search?index=secret','/evidence/search?start=2020-01-01T00:00:00Z&end=2020-01-03T00:00:00Z']:
        try:api(path);raise AssertionError('Unbounded query accepted')
        except urllib.error.HTTPError as err:assert err.code==400
    # Prove Kafka values match indexed normalized logs, not only broker offsets.
    values=framework('exec','-T','kafka','/opt/kafka/bin/kafka-console-consumer.sh','--bootstrap-server','kafka:9092','--topic','framework.logs.v1','--partition','0','--offset','earliest','--max-messages','48','--timeout-ms','15000')
    messages=[json.loads(x) for x in values.splitlines()]
    assert len(messages)==48 and len({m['event_id'] for m in messages})==48
    for m in messages:
        assert m==request('/lg-ten-logs-v1/_doc/'+m['event_id'])['_source']
    before=offset();time.sleep(6);assert offset()==before,'normal polls repeated events'
    framework('restart','connector');wait(healthy);time.sleep(4);assert offset()==before,'restart repeated events'
    # New records whose ingestion timestamps precede the saved horizon, but
    # remain inside the 30-second overlap. Still travel through Fluent Bit/Kafka.
    nonce=uuid.uuid4().hex
    rows=[{'event_time':'2020-01-02T00:00:00Z','host':'late-test','service':'late-test','severity':'INFO','message':f'Late arrival {nonce} {i}'} for i in range(2)]
    fixture=ROOT/'datasets/raw/connector-late.jsonl';fixture.parent.mkdir(parents=True,exist_ok=True)
    fixture.write_text(''.join(json.dumps(r)+'\n' for r in rows))
    digest=hashlib.sha256(fixture.read_bytes()).hexdigest()
    late_ids=[hashlib.sha256(f'demo\0{digest}\0{i}'.encode()).hexdigest() for i in (1,2)]
    start=(datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(seconds=10)).isoformat().replace('+00:00','Z')
    began=time.monotonic()
    command('run','--rm','--no-deps','log-replay','-dataset','/datasets/raw/connector-late.jsonl','-format','fixture','-source-id','demo','-rate','100','-start-time',start)
    wait(lambda:offset()>=before+2)
    assert offset()==before+2
    assert len(api('/evidence/ids',{'ids':late_ids})['evidence'])==2
    latency=time.monotonic()-began
    time.sleep(5);assert offset()==before+2,'late records repeated'
    print(json.dumps({'status':'passed','verified_kafka_payloads':48,'historical_database_evidence':2,'normal_poll_and_restart_duplicates':0,'late_records_published':2,'late_replay_to_framework_seconds':round(latency,3)}))
if __name__=='__main__':run()
