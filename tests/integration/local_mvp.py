"""Verify the separated localhost MVP with real BGL and controlled incident data."""
import datetime
import hashlib
import json
import os
import time
import uuid
from urllib.request import Request, urlopen

from ingestion import ROOT, command, request, wait
from detector import sql


def dashboard(path, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request('http://127.0.0.1:3000' + path, data=data, headers={'Content-Type': 'application/json'})
    with urlopen(req, timeout=60) as response:
        return response.read()


def api(path, payload=None):
    return json.loads(dashboard('/api' + path, payload))


def run():
    started = time.monotonic()
    assert b'LG1(0)' in dashboard('/')
    saved = api('/sources')['items'][0]
    source = saved['source_id']
    config = {key: saved[key] for key in ('source_id', 'name', 'index_pattern', 'credentials_env_ref')}
    config['endpoint'] = f"http://localhost:{os.getenv('OPENSEARCH_PORT', '9200')}"
    assert api('/sources/test', config)['connected']
    connected = api('/sources', config)
    assert connected['endpoint'].startswith('http://host.docker.internal:')
    assert b'LG1(0)' in dashboard('/sources/' + source)

    bgl = ROOT / 'datasets' / os.getenv('BGL_DATASET', 'raw/bgl/BGL_2k.log')
    content = bgl.read_bytes()
    digest = hashlib.sha256(content).hexdigest()
    lines = content.splitlines()
    bgl_ids = [hashlib.sha256(f'{source}\0{digest}\0{i}'.encode()).hexdigest()
               for i in (1, len(lines))]
    for event_id in bgl_ids:
        result = request('/lg-ten-logs-v1/_search', {'query': {'term': {'event_id': event_id}}})
        assert len(result['hits']['hits']) == 1, 'Run the BGL replay to completion first'
        event = result['hits']['hits'][0]['_source']
        assert 'label' not in event and 'label' not in event.get('attributes', {})

    nonce = uuid.uuid4().hex
    fixture = ROOT / 'datasets/raw' / f'local-mvp-{nonce}.jsonl'
    records = [json.loads(line) for line in (ROOT/'datasets/fixtures/sustained-outage.jsonl').read_text().splitlines()]
    fixture.write_text(''.join(json.dumps(dict(row, host=f'{row["host"]}-{nonce}')) + '\n' for row in records))
    digest = hashlib.sha256(fixture.read_bytes()).hexdigest()
    ids = {hashlib.sha256(f'{source}\0{digest}\0{i}'.encode()).hexdigest() for i in range(1, len(records)+1)}
    # One full detector window, with a future start near its leading edge.
    epoch = (int(time.time()) // 10 + 1) * 10 + 1
    stamp = datetime.datetime.fromtimestamp(epoch, datetime.timezone.utc).isoformat().replace('+00:00', 'Z')
    try:
        command('run', '--rm', '--no-deps', 'log-replay', '-dataset', f'/datasets/raw/{fixture.name}',
                '-format', 'fixture', '-source-id', source, '-rate', '100', '-start-time', stamp)
        incident_started = time.monotonic()
        def indexed():
            hits = request('/lg-ten-logs-v1/_search', {'size': len(ids), 'query': {'terms': {'event_id': sorted(ids)}}})
            docs = {h['_id']: h['_source'] for h in hits['hits']['hits']}
            return docs if set(docs) == ids else None

        docs = wait(indexed)
        wait(lambda: any(row['event_id'] in ids for row in api('/logs?limit=30')['items']))
        def published_alert():
            return next((row for row in api('/anomalies?limit=50')['items']
                         if set(row['anomaly']['log_ids']) == ids), None)

        row = wait(published_alert, timeout=120)
        alert = row['anomaly']
        assert not row['investigation_id'], 'Use manual investigation mode for this verification'
        anomaly_id = alert['anomaly_id']
        assert sql(f"SELECT published_at IS NOT NULL FROM detector_outbox WHERE anomaly_id='{anomaly_id}'") == 't'
        assert any(bucket['count'] for bucket in api('/logs/metrics?minutes=15')['activity'])
        detection_seconds = round(time.monotonic()-incident_started, 1)

        path = f'/anomalies/{anomaly_id}/investigation'
        provider = os.getenv('LOCAL_TEST_PROVIDER', 'gpt')
        job = api(path, {'provider': provider})
        assert api(path, {'provider': provider})['investigation_id'] == job['investigation_id']
        path = f'/investigations/{job["investigation_id"]}'
        def finished():
            result = api(path)
            return result if result['status'] in ('completed', 'inconclusive', 'failed') else None

        result = wait(finished, timeout=150)
        report = result['report']
        steps = api(path + '/steps')['items']
        assert result['status'] in ('completed', 'inconclusive') and report and steps, (result['status'], steps)
        assert {'supervisor','retrieval','analysis','verification'} <= {step['agent'] for step in steps}
        by_id = {}
        for evidence in report['evidence']:
            event = docs.get(evidence['event_id'])
            if event is None:
                event = request(f"/{evidence['index']}/_doc/{evidence['event_id']}")['_source']
            assert evidence['excerpt'] == event['message']
            assert evidence['timestamp'] == event['event_time']
            by_id[evidence['evidence_id']] = evidence
        assert by_id and all(i in by_id for h in report['hypotheses'] for i in h['evidence_ids'])
        print(json.dumps({'anomaly_id': anomaly_id, 'score': alert['score'],
                          'incident_indexed': len(docs), 'detection_seconds': detection_seconds,
                          'investigation_id': job['investigation_id'], 'report_status': result['status'],
                          'agent_events': len(steps), 'hypotheses': len(report['hypotheses']),
                          'verified_evidence_records': len(by_id), 'total_seconds': round(time.monotonic()-started, 1)}))
    finally:
        fixture.unlink(missing_ok=True)


if __name__ == '__main__':
    run()
