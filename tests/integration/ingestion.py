"""Real Step 1 smoke test. Requires running Compose services; leaves demo records."""
import hashlib,json,subprocess,time,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
COMPOSE=['docker','compose','-f','compose.simulation.yaml']
def command(*args):return subprocess.check_output(COMPOSE+list(args),cwd=ROOT,text=True)
def request(path,body=None):
    data=None if body is None else json.dumps(body).encode()
    req=urllib.request.Request('http://localhost:9200'+path,data=data,headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=10) as res:return json.load(res)
def wait(fn,timeout=90):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        result=fn()
        if result:return result
        time.sleep(1)
    raise AssertionError('Timed out waiting for pipeline')
def run():
    fixture=ROOT/'datasets/fixtures/controlled-incident.jsonl'
    rows=[json.loads(x) for x in fixture.read_text().splitlines()]
    digest=hashlib.sha256(fixture.read_bytes()).hexdigest()
    expected={hashlib.sha256(f'demo\0{digest}\0{i}'.encode()).hexdigest():row for i,row in enumerate(rows,1)}
    def search():
        result=request('/lg-ten-logs-v1/_search',{'size':100,'query':{'terms':{'event_id':list(expected)}}})['hits']['hits']
        return result if len(result)==len(rows) else None
    began=time.monotonic()
    command('run','--rm','--no-deps','log-replay','-dataset','/datasets/fixtures/controlled-incident.jsonl','-format','fixture','-rate','10','-source-id','demo')
    docs=wait(search)
    originals={h['_id']:h['_source']['ingested_at'] for h in docs}
    assert set(originals)==set(expected)
    for hit in docs:
        source=hit['_source'];raw=expected[hit['_id']]
        assert source['event_id']==hit['_id'] and source['schema_version']=='1.0.0'
        assert source['event_time']==raw['event_time'] and source['message']==raw['message']
        assert set(source)=={'schema_version','event_id','source_id','event_time','ingested_at','host','service','severity','message'}
    latency=time.monotonic()-began
    command('run','--rm','--no-deps','log-replay','-dataset','/datasets/fixtures/controlled-incident.jsonl','-format','fixture','-rate','10','-source-id','demo')
    def committed():
        out=command('exec','-T','kafka','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','kafka:9092','--describe','--group','simulation-indexer-v1')
        lines=[x.split() for x in out.splitlines() if x.startswith('simulation-indexer-v1 ')]
        return lines and all(x[3]==x[4] and x[5]=='0' for x in lines)
    time.sleep(4)
    wait(committed)
    assert {h['_id']:h['_source']['ingested_at'] for h in search()}==originals
    print(json.dumps({'status':'passed','indexed_records':len(docs),'replay_to_search_seconds':round(latency,3),'duplicate_replay':'same IDs, count and ingestion timestamps','indexer_group_lag':0}))
if __name__=='__main__':run()
