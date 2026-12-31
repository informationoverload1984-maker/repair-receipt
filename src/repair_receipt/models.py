"""Typed models for incident webhooks, retries, breakers, evals, decisions and receipts."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator


class IncidentStatus(str, Enum):
    RECEIVED = "RECEIVED"
    HEALED = "HEALED"
    AWAITING_ROLLBACK_APPROVAL = "AWAITING_ROLLBACK_APPROVAL"
    CIRCUIT_OPEN = "CIRCUIT_OPEN"
    ESCALATED = "ESCALATED"
    ROLLED_BACK = "ROLLED_BACK"
    ROLLBACK_REJECTED = "ROLLBACK_REJECTED"
    ROLLBACK_FAILED = "ROLLBACK_FAILED"


class BreakerState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


def parse_ts(value: str | datetime | None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class FailureRecord(BaseModel):
    at: datetime
    error_type: str = "unknown"

    @field_validator("at", mode="before")
    @classmethod
    def _ts(cls, v: Any) -> datetime:
        return parse_ts(v)


class RetryOutcome(BaseModel):
    """What the staging service returned for one retry attempt (synthetic in the examples)."""

    attempt: int = Field(ge=1)
    ok: bool
    status_code: int | None = None
    error_type: str | None = None


class PostActionMetrics(BaseModel):
    """Read-back of service health after an action."""

    health_status: int | None = None
    latency_p99_ms: float | None = None
    error_rate: float | None = None
    schema_ok: bool | None = None
    regressions: list[str] = Field(default_factory=list)


class Incident(BaseModel):
    """Normalised incident, whatever webhook shape it arrived in."""

    event_id: str
    source: Literal["n8n", "linear", "generic"]
    service: str
    error_type: str
    message: str = ""
    idempotent: bool = False
    operation: str = ""
    release: str | None = None
    previous_release: str | None = None
    occurred_at: datetime
    recent_failures: list[FailureRecord] = Field(default_factory=list)
    retry_outcomes: list[RetryOutcome] = Field(default_factory=list)
    post_action: PostActionMetrics | None = None
    rollback_post_action: PostActionMetrics | None = None
    external_ref: str | None = None


class RetryAttempt(BaseModel):
    attempt: int
    idempotency_key: str
    ok: bool
    status_code: int | None = None
    error_type: str | None = None


class CircuitBreakerSnapshot(BaseModel):
    service: str
    state: BreakerState
    failures_in_window: int
    threshold: int
    window_seconds: int
    opened_at: datetime | None = None
    cooldown_seconds: int


class EvalCheck(BaseModel):
    name: str
    observed: Any
    expected: str
    passed: bool


class EvalVerdict(BaseModel):
    passed: bool
    checks: list[EvalCheck]
    summary: str

    @property
    def failed_checks(self) -> list[str]:
        return [c.name for c in self.checks if not c.passed]


class RollbackProposal(BaseModel):
    incident_id: str
    service: str
    from_release: str | None
    to_release: str | None
    reason: str
    failed_checks: list[str] = Field(default_factory=list)


class RollbackDecision(BaseModel):
    decision: Literal["approve", "reject"]
    operator_id: str = Field(min_length=1, max_length=100)
    rationale: str = Field(default="", max_length=2000)


class TriageNote(BaseModel):
    summary: str
    runbook_rationale: str
    provider: str


class IncidentRecord(BaseModel):
    incident_id: str
    event_id: str
    source: str
    service: str
    error_type: str
    status: IncidentStatus
    duplicate_deliveries: int = 0
    policy_reason: str = ""
    attempts: list[RetryAttempt] = Field(default_factory=list)
    eval: EvalVerdict | None = None
    rollback_proposal: RollbackProposal | None = None
    decision: RollbackDecision | None = None
    rollback_eval: EvalVerdict | None = None
    triage: TriageNote | None = None
    incident: Incident
    created_at: str
    updated_at: str


class ReceiptEntry(BaseModel):
    seq: int
    ts: str
    event_type: str
    incident_id: str
    payload: dict[str, Any]
    prev_hash: str
    entry_hash: str
    signature: str


class ChainVerification(BaseModel):
    ok: bool
    entries: int
    head_hash: str
    broken_at: int | None = None
    detail: str


class IngestResult(BaseModel):
    incident: IncidentRecord
    duplicate: bool = False
