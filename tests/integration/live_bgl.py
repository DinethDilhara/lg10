"""Check a running live BGL replay and a fresh manual investigation via Next.js."""
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError

from ingestion import request, wait
from local_mvp import api


def ready(path):
    try:
        return api(path)
    except (HTTPError, URLError):
        return None


def run():
    began = datetime.now(timezone.utc)
    wait(lambda: ready('/health'))
    first = wait(lambda: ready('/logs?limit=1') and api('/logs?limit=1')['items'])[0]

    def fresh_log():
        newest = api('/logs?limit=1')['items'][0]
        log = newest['log']
        when = datetime.fromisoformat(log['ingested_at'].replace('Z', '+00:00'))
        return newest if newest['event_id'] != first['event_id'] and when > began and log.get('attributes', {}).get('original_timestamp') else None

    newest = wait(fresh_log)
    metrics = api('/logs/metrics?minutes=15')
    assert metrics['total'] > 0 and metrics['total'] == sum(point['count'] for point in metrics['activity'])

    def new_alert():
        for row in api('/anomalies?limit=50')['items']:
            detected = datetime.fromisoformat(row['created_at'].replace('Z', '+00:00'))
            if detected < began or row['investigation_id']:
                continue
            alert = row['anomaly']
            # Validate provenance instead of inferring the dataset from the source name.
            event = request('/lg-ten-logs-v1/_doc/' + alert['log_ids'][0])['_source']
            if event.get('attributes', {}).get('original_timestamp'):
                return alert

    alert = wait(new_alert, timeout=130)
    job = api('/anomalies/' + alert['anomaly_id'] + '/investigation', {'provider': 'gpt'})
    path = '/investigations/' + job['investigation_id']
    states = set()

    def terminal():
        report = api(path)
        states.add(report['status'])
        return report if report['status'] in ('completed', 'inconclusive', 'failed') else None

    result = wait(terminal, timeout=150)
    steps = api(path + '/steps')['items']
    assert result['status'] in ('completed', 'inconclusive'), (result['status'], steps)
    report = result['report']
    assert report['evidence']
    for item in report['evidence']:
        record = request(f"/{item['index']}/_doc/{item['event_id']}")['_source']
        assert item['excerpt'] == record['message'] and item['timestamp'] == record['event_time']
    print({
        'latest_bgl_ingested_at': newest['log']['ingested_at'],
        'chart_count': metrics['total'], 'anomaly_id': alert['anomaly_id'], 'score': alert['score'],
        'investigation_id': job['investigation_id'], 'observed_states': sorted(states),
        'agent_events': len(steps), 'verified_evidence': len(report['evidence']),
        'hypotheses': len(report['hypotheses']),
    })


if __name__ == '__main__':
    run()
