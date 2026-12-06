"""Real Step 3 demo: replay -> indexing -> connector -> fitted ML -> DB/Kafka."""
import datetime
import hashlib
import json
import subprocess
import time
import uuid
from pathlib import Path
from ingestion import ROOT, command, request, wait

def framework(*args):
    return subprocess.check_output(["docker", "compose", *args], cwd=ROOT, text=True)

def sql(statement):
    return subprocess.check_output(
        ['docker','compose','exec','-T','postgres','sh','-ec','psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -At'],
        input=statement,cwd=ROOT,text=True).strip()

def run():
    metadata=json.loads((ROOT/'models/detector/metadata.json').read_text())
    version=metadata['model_version']
    fixture=[json.loads(line) for line in (ROOT/'datasets/fixtures/sustained-outage.jsonl').read_text().splitlines()]
    nonce=uuid.uuid4().hex
    baseline=fixture[:40]
    incident=fixture
    starts={}
    identifiers={}
    began=time.monotonic()
    # Both groups are new test records. Host changes do not affect the features.
    epoch=int(time.time())//10*10
    for name,rows,start_epoch in [('normal',baseline,epoch-10+1),('incident',incident,epoch+1)]:
        prepared=[dict(row,host=row['host']+'-'+name+'-'+nonce) for row in rows]
        path=ROOT/f'datasets/raw/detector-{name}.jsonl'
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(''.join(json.dumps(row,sort_keys=True)+'\n' for row in prepared))
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        identifiers[name]=[hashlib.sha256(f'demo\0{digest}\0{i}'.encode()).hexdigest() for i in range(1,len(rows)+1)]
        stamp=datetime.datetime.fromtimestamp(start_epoch,datetime.timezone.utc).isoformat().replace('+00:00','Z')
        starts[name]=datetime.datetime.fromtimestamp(start_epoch//10*10,datetime.timezone.utc).isoformat().replace('+00:00','Z')
        command('run','--rm','--no-deps','log-replay','-dataset',f'/datasets/raw/detector-{name}.jsonl','-format','fixture','-rate','100','-source-id','demo','-start-time',stamp)
    def scores():
        result=sql(f"SELECT coalesce(json_agg(row_to_json(t)),'[]') FROM (SELECT window_start,score,threshold,is_anomaly,feature_summary,log_ids FROM detector_windows WHERE model_version='{version}' AND source_id='demo' AND window_start IN ('{starts['normal']}','{starts['incident']}') ORDER BY window_start) t;")
        values=json.loads(result)
        return values if len(values)==2 else None
    windows=wait(scores,timeout=120)
    normal,incident_score=windows
    assert set(normal['log_ids'])==set(identifiers['normal'])
    assert set(incident_score['log_ids'])==set(identifiers['incident'])
    assert not normal['is_anomaly'],normal
    assert incident_score['is_anomaly'],incident_score
    raw=sql(f"SELECT payload::text FROM anomalies WHERE model_version='{version}' AND source_id='demo' AND window_start='{starts['incident']}';")
    alert=json.loads(raw)
    assert alert['feature_summary']['event_count']==80
    assert alert['feature_summary']['error_count']==37
    assert alert['feature_summary']['event_time_start'].startswith('2020-01-01')
    assert set(alert['log_ids'])==set(identifiers['incident'])
    for identifier in alert['log_ids']:
        indexed=request('/lg-ten-logs-v1/_doc/'+identifier)['_source']
        assert indexed['source_id']==alert['source_id']
    wait(lambda:sql(f"SELECT published_at IS NOT NULL FROM detector_outbox WHERE anomaly_id='{alert['anomaly_id']}';")=='t')
    # Read actual broker data, not merely the publication flag.
    total=int(framework('exec','-T','kafka','/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','kafka:9092','--topic','framework.anomalies.v1').strip().split(':')[-1])
    messages=framework('exec','-T','kafka','/opt/kafka/bin/kafka-console-consumer.sh','--bootstrap-server','kafka:9092','--topic','framework.anomalies.v1','--partition','0','--offset','earliest','--max-messages',str(total),'--timeout-ms','15000')
    assert alert in [json.loads(line) for line in messages.splitlines()]
    latency=time.monotonic()-began
    # Inject an identical normalized framework event to test at-least-once delivery.
    duplicate=request('/lg-ten-logs-v1/_doc/'+identifiers['incident'][0])['_source']
    subprocess.run(['docker','compose','exec','-T','kafka','/opt/kafka/bin/kafka-console-producer.sh','--bootstrap-server','kafka:9092','--topic','framework.logs.v1'],
                   input=json.dumps(duplicate)+'\n',text=True,cwd=ROOT,check=True,capture_output=True)
    framework('restart','anomaly-detection')
    def caught_up():
        status=framework('ps','--format','json','anomaly-detection').strip()
        if not status or json.loads(status).get('Health')!='healthy':
            return False
        group='detector-'+version
        out=framework('exec','-T','kafka','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group',group)
        lines=[line.split() for line in out.splitlines() if line.startswith(group+' ')]
        return lines and all(line[3]==line[4] and line[5]=='0' for line in lines)
    wait(caught_up)
    assert sql(f"SELECT count(*) FROM detector_events WHERE model_version='{version}' AND source_id='demo' AND event_id='{duplicate['event_id']}';")=='1'
    assert sql(f"SELECT count(*) FROM anomalies WHERE anomaly_id='{alert['anomaly_id']}';")=='1'
    after=int(framework('exec','-T','kafka','/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','kafka:9092','--topic','framework.anomalies.v1').strip().split(':')[-1])
    assert after==total,'restart republished an acknowledged outbox entry'
    result={'status':'passed','model_version':version,'threshold':metadata['threshold'],'normal_score':normal['score'],'incident_score':incident_score['score'],
            'anomaly_id':alert['anomaly_id'],'referenced_logs':len(alert['log_ids']),'replay_to_verified_alert_seconds':round(latency,3),'duplicate_and_restart':'no additional stored alert or Kafka publication'}
    (ROOT/'artifacts').mkdir(exist_ok=True)
    (ROOT/'artifacts/step3-demo.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result))
if __name__=='__main__':run()
