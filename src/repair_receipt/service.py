"""Orchestration: ingest, breaker check, bounded retry, eval gate, human rollback decision."""

from __future__ import annotations

import threading
from datetime import datetime, timezone
from typing import Any

from repair_receipt.eval_gate import run_eval_gate
from repair_receipt.models import (
    BreakerState,
    IncidentRecord,
    IncidentStatus,
    IngestResult,
    RollbackDecision,
    RollbackProposal,
)
from repair_receipt.receipts import IntegrityError, Store, utc_now
from repair_receipt.state_machine import CircuitBreaker, plan_retries, retry_allowed
from repair_receipt.triage_adapter import TriageAdapter
from repair_receipt.webhooks import parse_webhook


class DecisionConflict(Exception):
    """The incident is not in a state that accepts this decision."""


class NotFound(Exception):
    pass


class RepairService:
    def __init__(self, store: Store, adapter: TriageAdapter | None = None, breaker: CircuitBreaker | None = None) -> None:
        self.store = store
        self.adapter = adapter or TriageAdapter(grok_api_key="", local_url="")
        self.breaker = breaker or CircuitBreaker()
        # A tampered database must still let the API and CLI start and report the problem.
        if store.verify_chain().ok:
            saved = store.get_kv("breaker")
            if saved:
                self.breaker.load(saved)
        self.lock = threading.RLock()

    def _check_integrity(self) -> None:
        self.store.assert_integrity()
        saved = self.store.get_kv("breaker")
        if saved is not None:
            self.breaker.load(saved)

    def _save_breaker(self) -> None:
        self.store.set_kv("breaker", self.breaker.dump())

    # ----- ingest -----

    def ingest(self, payload: Any) -> IngestResult:
        incident = parse_webhook(payload)
        with self.lock:
            self._check_integrity()
            existing = self.store.get_by_event_id(incident.event_id)
            if existing is not None:
                existing.duplicate_deliveries += 1
                existing.updated_at = utc_now()
                with self.store._transaction():
                    self.store.save_incident(existing)
                    self.store.append(
                        "duplicate_ignored",
                        existing.incident_id,
                        {"event_id": incident.event_id, "delivery": existing.duplicate_deliveries + 1, "action": "none"},
                    )
                return IngestResult(incident=existing, duplicate=True)

            incident_id = self.store.next_incident_id()
            now = utc_now()
            rec = IncidentRecord(
                incident_id=incident_id,
                event_id=incident.event_id,
                source=incident.source,
                service=incident.service,
                error_type=incident.error_type,
                status=IncidentStatus.RECEIVED,
                incident=incident,
                created_at=now,
                updated_at=now,
            )
            self.store.append(
                "incident_received",
                incident_id,
                {"event_id": incident.event_id, "source": incident.source, "service": incident.service, "error_type": incident.error_type},
            )

            now_dt = incident.occurred_at
            self.breaker.record_failure(incident.service, [f.at for f in incident.recent_failures] + [now_dt])
            halt, state = self.breaker.evaluate(incident.service, now_dt)

            if halt:
                snap = next(s for s in self.breaker.snapshot(now_dt) if s.service == incident.service)
                rec.status = IncidentStatus.CIRCUIT_OPEN
                rec.policy_reason = (
                    f"circuit breaker OPEN for {incident.service}: {snap.failures_in_window} failures within "
                    f"{snap.window_seconds}s (threshold {snap.threshold}); automated retries halted, human review required"
                )
                self.store.append(
                    "circuit_opened",
                    incident_id,
                    {"service": incident.service, "failures_in_window": snap.failures_in_window, "threshold": snap.threshold},
                )
            else:
                allowed, reason = retry_allowed(incident)
                if not allowed:
                    rec.policy_reason = reason
                    if incident.previous_release:
                        self._queue_rollback(rec, reason, [])
                    else:
                        rec.status = IncidentStatus.ESCALATED
                        self.store.append("escalated", incident_id, {"reason": reason})
                else:
                    rec.attempts = plan_retries(incident)
                    for a in rec.attempts:
                        self.store.append("retry_attempt", incident_id, a.model_dump())
                    last = rec.attempts[-1] if rec.attempts else None
                    if last and last.ok:
                        rec.eval = run_eval_gate(incident.post_action)
                        self.store.append("eval_gate", incident_id, rec.eval.model_dump())
                        if rec.eval.passed:
                            rec.status = IncidentStatus.HEALED
                            rec.policy_reason = f"{reason}; retry #{last.attempt} succeeded and the eval gate passed"
                            self.breaker.record_success(incident.service)
                            self.store.append("healed", incident_id, {"attempt": last.attempt, "eval": rec.eval.summary})
                        else:
                            self.breaker.record_probe_failure(incident.service, now_dt)
                            self._queue_rollback(rec, f"retry #{last.attempt} returned but the eval gate failed: {rec.eval.summary}", rec.eval.failed_checks)
                    else:
                        self.breaker.record_probe_failure(incident.service, now_dt)
                        self._queue_rollback(rec, f"{len(rec.attempts)} safe retries exhausted without success", [])
                if state == BreakerState.HALF_OPEN:
                    rec.policy_reason += " (breaker half-open probe)"

            self._save_breaker()
            rec.triage = self.adapter.triage(rec)
            rec.updated_at = utc_now()
            self.store.save_incident(rec)
            return IngestResult(incident=rec, duplicate=False)

    def _queue_rollback(self, rec: IncidentRecord, reason: str, failed: list[str]) -> None:
        inc = rec.incident
        rec.status = IncidentStatus.AWAITING_ROLLBACK_APPROVAL
        rec.policy_reason = reason
        rec.rollback_proposal = RollbackProposal(
            incident_id=rec.incident_id,
            service=rec.service,
            from_release=inc.release,
            to_release=inc.previous_release,
            reason=reason,
            failed_checks=failed,
        )
        self.store.append("rollback_proposed", rec.incident_id, rec.rollback_proposal.model_dump())

    # ----- human decision -----

    def decide(self, incident_id: str, decision: RollbackDecision) -> IncidentRecord:
        with self.lock:
            self._check_integrity()
            rec = self.store.get_incident(incident_id)
            if rec is None:
                raise NotFound(incident_id)
            if rec.status == IncidentStatus.HEALED:
                raise DecisionConflict(f"{incident_id} already healed; there is nothing to roll back")
            if rec.decision is not None:
                raise DecisionConflict(f"{incident_id} already has a decision ({rec.decision.decision} by {rec.decision.operator_id})")
            if rec.status != IncidentStatus.AWAITING_ROLLBACK_APPROVAL:
                raise DecisionConflict(f"{incident_id} is {rec.status.value}; no rollback is awaiting approval")

            rec.decision = decision
            if decision.decision == "reject":
                rec.status = IncidentStatus.ROLLBACK_REJECTED
                self.store.append(
                    "rollback_rejected",
                    incident_id,
                    {"operator_id": decision.operator_id, "rationale": decision.rationale, "rollback_executed": False},
                )
            else:
                proposal = rec.rollback_proposal
                current = self.store.list_incidents(service=rec.service)
                newer_release = None
                for other in current:
                    if other.incident_id > rec.incident_id and other.incident.release and other.incident.release != rec.incident.release:
                        newer_release = other.incident.release
                if newer_release:
                    rec.status = IncidentStatus.ROLLBACK_FAILED
                    self.store.append(
                        "rollback_blocked",
                        incident_id,
                        {"operator_id": decision.operator_id, "reason": f"service moved to release {newer_release} since the proposal"},
                    )
                else:
                    if rec.incident.rollback_post_action is not None:
                        rec.rollback_eval = run_eval_gate(rec.incident.rollback_post_action)
                    ok = rec.rollback_eval is None or rec.rollback_eval.passed
                    rec.status = IncidentStatus.ROLLED_BACK if ok else IncidentStatus.ROLLBACK_FAILED
                    self.store.append(
                        "rollback_executed" if ok else "rollback_failed",
                        incident_id,
                        {
                            "operator_id": decision.operator_id,
                            "rationale": decision.rationale,
                            "from_release": proposal.from_release if proposal else None,
                            "to_release": proposal.to_release if proposal else None,
                            "post_rollback_eval": rec.rollback_eval.summary if rec.rollback_eval else "not reported",
                        },
                    )
            rec.updated_at = utc_now()
            self.store.save_incident(rec)
            return rec

    # ----- reads -----

    def breakers(self) -> list:
        self._check_integrity()
        now = datetime.now(timezone.utc)
        latest = [i.incident.occurred_at for i in self.store.list_incidents()]
        if latest:
            now = max([now] + latest)
        return self.breaker.snapshot(now)
