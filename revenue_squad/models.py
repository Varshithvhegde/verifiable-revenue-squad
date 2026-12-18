from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class BudgetConfig(BaseModel):
    max_steps: int = 25
    max_cost_usd: float = 0.50
    model: str = "gpt-4o-mini"


class LLMUsage(BaseModel):
    llm_calls: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: float = 0.0
    steps_used: int = 0


class ColumnProfile(BaseModel):
    name: str
    logical_type: str
    null_count: int
    null_pct: float
    distinct_count: int | None = None
    nonfinite_count: int = 0
    min_value: Any = None
    max_value: Any = None


class DatasetProfile(BaseModel):
    row_count: int
    columns: list[ColumnProfile]
    source_fingerprint: str
    source_path: str
    min_pickup_datetime: str | None = None
    max_pickup_datetime: str | None = None
    out_of_month_rows: int = 0
    warnings: list[str] = Field(default_factory=list)


class DriftDecision(BaseModel):
    status: Literal["COMPATIBLE", "ADAPTED", "AMBIGUOUS", "BREAKING"]
    mapping: dict[str, str] = Field(default_factory=dict)
    reasons: list[str] = Field(default_factory=list)
    schema_fingerprint: str
    llm_used: bool = False
    tool_calls: list[dict[str, Any]] = Field(default_factory=list)


class VerificationResult(BaseModel):
    status: Literal["ACCEPTED", "REJECTED"]
    checks: list[dict[str, Any]]
    errors: list[str] = Field(default_factory=list)
    metrics: dict[str, Any] = Field(default_factory=dict)
    tool_calls: list[dict[str, Any]] = Field(default_factory=list)
    audit_summary: str | None = None


class RunState(BaseModel):
    run_id: str
    month: str
    status: str = "RUNNING"
    current_stage: str = "STARTED"
    source_fingerprint: str | None = None
    schema_fingerprint: str | None = None
    repair_attempts: int = 0
    step_count: int = 0
    total_tokens: int = 0
    total_cost_usd: float = 0.0
    refusal_reason: str | None = None
