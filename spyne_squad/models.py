from __future__ import annotations
from typing import Any, Literal
from pydantic import BaseModel, Field

class ColumnProfile(BaseModel):
    name: str
    logical_type: str
    null_count: int
    null_pct: float
    distinct_count: int | None = None
    min_value: Any = None
    max_value: Any = None

class DatasetProfile(BaseModel):
    row_count: int
    columns: list[ColumnProfile]
    source_fingerprint: str
    source_path: str
    warnings: list[str] = Field(default_factory=list)

class DriftDecision(BaseModel):
    status: Literal["COMPATIBLE", "AMBIGUOUS", "BREAKING"]
    mapping: dict[str, str] = Field(default_factory=dict)
    reasons: list[str] = Field(default_factory=list)
    schema_fingerprint: str

class VerificationResult(BaseModel):
    status: Literal["ACCEPTED", "REJECTED"]
    checks: list[dict[str, Any]]
    errors: list[str] = Field(default_factory=list)
    metrics: dict[str, Any] = Field(default_factory=dict)

class RunState(BaseModel):
    run_id: str
    month: str
    status: str = "RUNNING"
    current_stage: str = "STARTED"
    source_fingerprint: str | None = None
    schema_fingerprint: str | None = None
    repair_attempts: int = 0
    refusal_reason: str | None = None
