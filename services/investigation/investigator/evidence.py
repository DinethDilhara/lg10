import hashlib
import json
import re
from datetime import datetime, timedelta
import httpx
from .contracts import validate

# Exclude likely credential-bearing records entirely; never alter a cited excerpt.
SECRET = re.compile(r'(?i)(bearer\s+\S+|sk-[A-Za-z0-9_-]{12,}|(?:password|passwd|api[_-]?key|secret|access[_-]?token)\s*[=:]\s*\S+)')

def instant(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))

def utc(value):
    return value.isoformat().replace('+00:00', 'Z')

class Connector:
    def __init__(self, url, client=None):
        self.client = client or httpx.AsyncClient(base_url=url, timeout=10, follow_redirects=False)

    async def request(self, method, path, **kwargs):
        async with self.client.stream(method, path, **kwargs) as response:
            response.raise_for_status()
            data = bytearray()
            async for chunk in response.aiter_bytes():
                data.extend(chunk)
                if len(data) > 2_000_000:
                    raise ValueError('connector_response_too_large')
        return json.loads(data)

    async def ids(self, ids):
        if not ids or len(ids) > 100:
            raise ValueError('invalid_id_count')
        result = await self.request('POST', '/evidence/ids', json={'ids': ids})
        if any(row['event_id'] not in ids for row in result['evidence']):
            raise ValueError('unexpected_evidence_id')
        return result['evidence']

    async def search(self, anomaly, plan, seed, retry):
        bounds = anomaly['feature_summary']
        first = instant(bounds['event_time_start'])
        last = instant(bounds['event_time_end'])
        if last < first:
            raise ValueError('invalid_event_time_order')
        start = first - timedelta(seconds=300 if retry else plan.lookback_seconds)
        end = last + timedelta(seconds=60 if retry else plan.forward_seconds)
        if end - start > timedelta(days=1):
            # A replay window may include old events spread across multiple days.
            # The original seed IDs still provide evidence across that full span.
            end = start + timedelta(days=1)
        params = {'start': utc(start), 'end': utc(end), 'limit': 100}
        if not retry:
            for key in ('host', 'service'):
                value = getattr(plan, key)
                if value and len(value.encode()) <= 256 and value in {r['log'][key] for r in seed}:
                    params[key] = value
        result = await self.request('GET', '/evidence/search', params=params)
        rows = result['evidence']
        if len(rows) > 100 or any(not start <= instant(r['timestamp']) <= end for r in rows):
            raise ValueError('evidence_outside_search_bounds')
        return rows, result.get('possibly_truncated', False)

    async def close(self):
        await self.client.aclose()

def collect(rows, source_id):
    evidence, seen, excluded, chars = [], {}, 0, 0
    # Prefer error context before routine traffic when the bounded prompt fills up.
    rows = sorted(rows, key=lambda r: (r['log']['severity'] not in ('ERROR','FATAL','CRITICAL'), r['timestamp'], r['event_id']))
    for row in rows:
        log = validate('log', row['log'])
        if (row['source_id'] != source_id or log['source_id'] != source_id or
            row['event_id'] != log['event_id'] or row['timestamp'] != log['event_time'] or
            row['excerpt'] != log['message'] or not isinstance(row['index'], str) or not row['index']):
            raise ValueError('invalid_evidence_provenance')
        identity = (source_id, row['index'], row['event_id'])
        if identity in seen:
            if seen[identity] != row:
                raise ValueError('conflicting_evidence')
            continue
        seen[identity] = row
        # Keep provenance and messages exact, but never send attributes or credentials.
        if SECRET.search(json.dumps(row)) or len(row['excerpt']) > 2000 or not row['excerpt']:
            excluded += 1
            continue
        item = {k: row[k] for k in ('source_id', 'index', 'event_id', 'timestamp', 'excerpt')}
        item['evidence_id'] = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        size = len(json.dumps(item))
        if len(evidence) >= 100 or chars + size > 24000:
            excluded += 1
            continue
        evidence.append(item)
        chars += size
    return evidence, excluded
