import json
import os
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit
from datetime import datetime
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import BaseModel, ConfigDict, Field, AfterValidator, WithJsonSchema, field_validator

ROOT = Path(os.environ['CONTRACTS_DIR']) if os.getenv('CONTRACTS_DIR') else Path(__file__).resolve().parents[3] / 'packages/contracts/v1'
def contract(name):
    schema=json.loads((ROOT/f'{name}.schema.json').read_text())
    validator=Draft202012Validator(schema,format_checker=FormatChecker())
    def check(value):
        if not validator.is_valid(value): raise ValueError(f'invalid {name} contract')
        return value
    return Annotated[dict,AfterValidator(check),WithJsonSchema(schema)]
Log=contract('log')
Anomaly=contract('anomaly')
Report=contract('investigation')
ID=Annotated[str,Field(min_length=1,max_length=256,pattern=r'^[A-Za-z0-9][A-Za-z0-9._:/-]*$')]
Status=Literal['pending','running','completed','inconclusive','failed']

class Model(BaseModel):
    model_config=ConfigDict(extra='forbid')

class SourceConfig(Model):
    source_id: ID
    name: str = Field(min_length=1,max_length=256)
    endpoint: str = Field(max_length=2048)
    index_pattern: str = Field(min_length=1,max_length=256,pattern=r'^[a-z0-9][a-z0-9._*-]*$')
    credentials_env_ref: Literal['SOURCE'] | None = None

    @field_validator('endpoint')
    @classmethod
    def origin(cls,value):
        u=urlsplit(value)
        if u.scheme not in ('http','https') or not u.hostname or u.username is not None or u.password is not None or u.path not in ('','/') or u.query or u.fragment:
            raise ValueError('endpoint must be an HTTP(S) origin without credentials')
        try: u.port
        except ValueError: raise ValueError('invalid port')
        # Translate the browser's localhost demo URL only for the configured port.
        demo_port = int(os.getenv('LOCAL_OPENSEARCH_PORT', '9200'))
        if u.scheme == 'http' and u.hostname in ('localhost', '127.0.0.1', '::1') and u.port == demo_port:
            return f'http://host.docker.internal:{demo_port}'
        return value.rstrip('/')

    def connector_payload(self):
        return self.model_dump(exclude={'name'})

class SourceView(SourceConfig):
    enabled: bool
    status: Literal['untested','connected','error']
    last_error: str | None
    created_at: datetime
    updated_at: datetime

class Sources(Model):
    items: list[SourceView]

class ConnectionTest(Model):
    connected: bool
    source_id: str

class Evidence(Model):
    source_id: ID
    index: str
    event_id: ID
    timestamp: str
    excerpt: str
    log: Log

class Logs(Model):
    items: list[Evidence]
    next_cursor: str | None

class AnomalyView(Model):
    anomaly: Anomaly
    investigation_id: str | None
    investigation_status: Status | None
    created_at: datetime

class Anomalies(Model):
    items: list[AnomalyView]
    next_cursor: str | None

class InvestigationView(Model):
    investigation_id: str
    anomaly_id: str
    status: Status
    report: Report | None
    duration_ms: int | None
    attempt_count: int
    created_at: datetime
    updated_at: datetime

class Step(Model):
    execution_event_id: str
    sequence: int
    agent: Literal['supervisor','retrieval','analysis','verification']
    status: Literal['started','completed','failed']
    occurred_at: datetime
    summary: str

class Steps(Model):
    items: list[Step]
    next_after: int | None
    investigation_status: Status

class Health(Model):
    status: Literal['ok','degraded']
    api: Literal['ok'] = 'ok'
    postgres: Literal['ok','unavailable']
    connector: Literal['ok','unavailable']

class ActivityBucket(Model):
    time: datetime
    count: int = Field(ge=0)

class SeverityBucket(Model):
    name: str
    count: int = Field(ge=0)

class LogMetrics(Model):
    start: datetime
    end: datetime
    total: int = Field(ge=0)
    activity: list[ActivityBucket]
    severity: list[SeverityBucket]

class InvestigationLink(Model):
    investigation_id: str
    status: Status

class InvestigationRequest(Model):
    provider: Literal['gpt', 'gemini'] | None = None
