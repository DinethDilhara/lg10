"""Verify the downloaded BGL sample after replay through the real pipeline."""
import datetime,hashlib,json,os
from ingestion import ROOT,request,wait

def run():
    source = os.getenv('SOURCE_ID', 'demo')
    path=ROOT/'datasets'/os.getenv('BGL_DATASET','raw/bgl/BGL_2k.log');raw=path.read_bytes();lines=raw.decode().splitlines()
    digest=hashlib.sha256(raw).hexdigest()
    def all_docs():
        expected = [hashlib.sha256(f'{source}\0{digest}\0{i}'.encode()).hexdigest() for i in range(1, len(lines)+1)]
        hits = []
        for start in range(0, len(expected), 2000):
            batch = expected[start:start+2000]
            hits.extend(request('/lg-ten-logs-v1/_search',{'size':len(batch),'query':{'terms':{'event_id':batch}}})['hits']['hits'])
        return hits if len(hits)==len(lines) else None
    docs={h['_id']:h['_source'] for h in wait(all_docs)}
    labels={x['event_id']:x for x in map(json.loads,(ROOT/'datasets/labels/bgl-replay.jsonl').read_text().splitlines())}
    for number,line in enumerate(lines,1):
        fields=line.split(maxsplit=9)
        event_id=hashlib.sha256(f'{source}\0{digest}\0{number}'.encode()).hexdigest()
        event=docs[event_id]
        assert event['message']==fields[9]
        assert event['event_time']==datetime.datetime.fromtimestamp(int(fields[1]),datetime.timezone.utc).isoformat().replace('+00:00','Z')
        assert event['attributes']=={'original_timestamp':fields[4],'category':fields[6]}
        assert labels[event_id]['label']==fields[0]
        assert 'label' not in event
    print(json.dumps({'status':'passed','BGL_indexed_records':len(docs),'separate_labels_verified':len(lines),'timestamp_message_and_ID_checks':len(lines)}))
if __name__=='__main__':run()
