from typing import Literal, TypedDict
from pydantic import BaseModel, ConfigDict, Field

class Strict(BaseModel):
    model_config = ConfigDict(extra='forbid')

class SearchPlan(Strict):
    lookback_seconds: int = Field(ge=0, le=300)
    forward_seconds: int = Field(ge=0, le=60)
    host: str | None
    service: str | None

class Citation(Strict):
    evidence_id: str
    excerpt: str = Field(min_length=1, max_length=2000)

class Hypothesis(Strict):
    hypothesis_id: str = Field(pattern=r'^[A-Za-z0-9][A-Za-z0-9._:/-]*$', max_length=256)
    claim: str = Field(min_length=1, max_length=1500)
    citations: list[Citation] = Field(min_length=1, max_length=8)
    confidence: float = Field(ge=0, le=1)
    uncertainty: str = Field(min_length=1, max_length=1000)

class Analysis(Strict):
    hypotheses: list[Hypothesis] = Field(max_length=3)

class Assessment(Strict):
    hypothesis_id: str
    semantic_support: Literal['supported', 'unsupported', 'uncertain']
    summary: str = Field(min_length=1, max_length=800)

class Verification(Strict):
    checks: list[Assessment] = Field(max_length=3)

class State(TypedDict):
    anomaly: dict
    evidence: list[dict]
    hypotheses: list[dict]
    verification: dict
    retry_count: int
    execution_events: list[dict]
    plan: dict
    route: str
    final_report: dict
