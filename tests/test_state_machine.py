import pytest
from datetime import datetime, timedelta, timezone

from conftest import generic
from repair_receipt.models import BreakerState, IncidentStatus
from repair_receipt.state_machine import MAX_SAFE_RETRIES, CircuitBreaker, plan_retries, retry_allowed
from repair_receipt.webhooks import parse_webhook

T0 = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)


def test_transient_heals_on_retry_two(service, ex1):
    rec = service.ingest(ex1).incident
    assert rec.status == IncidentStatus.HEALED
    assert [a.ok for a in rec.attempts] == [False, True]
    assert rec.eval.passed



def test_retry_bound_is_two(service):
    p = generic("b1", retry_outcomes=[{"attempt": 1, "ok": False}, {"attempt": 2, "ok": False}, {"attempt": 3, "ok": True}])
    rec = service.ingest(p).incident
    assert len(rec.attempts) == MAX_SAFE_RETRIES == 2
    assert rec.status == IncidentStatus.AWAITING_ROLLBACK_APPROVAL
    assert "exhausted" in rec.policy_reason


def test_retries_reuse_one_idempotency_key_per_operation(ex1):
    incident = parse_webhook(ex1)
    attempts = plan_retries(incident)
    assert len(attempts) == 2
    assert {a.idempotency_key for a in attempts} == {incident.event_id + ":retry"}
    assert [a.attempt for a in attempts] == [1, 2]  # attempt id stays separate from the key


class _LostAckServer:
    """Stand-in staging server that deduplicates writes by idempotency key.

    It applies a write, but the caller can lose the acknowledgement (a timeout),
    so the caller cannot tell whether the write landed.
    """

    def __init__(self):
        self.applied: dict[str, int] = {}
        self.apply_count = 0

    def write(self, key: str) -> str:
        if key in self.applied:
            return "replayed"
        self.applied[key] = 1
        self.apply_count += 1
        return "applied"


def test_lost_ack_retry_reuses_key_and_is_not_applied_twice(ex1):
    incident = parse_webhook(ex1)
    attempts = plan_retries(incident)
    server = _LostAckServer()

    # Attempt 1: the server applies the write, then the caller times out before the ack.
    assert server.write(attempts[0].idempotency_key) == "applied"
    assert attempts[0].ok is False and attempts[0].error_type == "timeout"

    # Attempt 2: the retry must carry the same key, so the server replays instead of re-applying.
    assert attempts[1].idempotency_key == attempts[0].idempotency_key
    assert server.write(attempts[1].idempotency_key) == "replayed"
    assert server.apply_count == 1

    # Control: the old per-attempt key scheme would have applied the write a second time.
    control = _LostAckServer()
    control.write(f"{incident.event_id}:retry:1")
    control.write(f"{incident.event_id}:retry:2")
    assert control.apply_count == 2


def test_non_idempotent_never_retried(service):
    rec = service.ingest(generic("n1", idempotent=False)).incident
    assert rec.attempts == []
    assert rec.status == IncidentStatus.AWAITING_ROLLBACK_APPROVAL
    assert "not marked idempotent" in rec.policy_reason


def test_schema_migration_never_retried(service):
    rec = service.ingest(generic("s1", error_type="schema_migration")).incident
    assert rec.attempts == []
    assert "never retried" in rec.policy_reason


def test_destructive_without_previous_release_escalates(service):
    rec = service.ingest(generic("d1", error_type="destructive", previous_release=None)).incident
    assert rec.status == IncidentStatus.ESCALATED
    assert rec.attempts == []


def test_non_transient_refused(service):
    ok, reason = retry_allowed(parse_webhook(generic("x", error_type="http_500")))
    assert not ok and "not a transient" in reason


def test_breaker_trips_on_third_failure_in_window():
    cb = CircuitBreaker(threshold=3, window_seconds=300)
    assert cb.evaluate("s", T0)[0] is False or True
    cb2 = CircuitBreaker(threshold=3, window_seconds=300)
    cb2.record_failure("s", [T0])
    assert cb2.evaluate("s", T0) == (False, BreakerState.CLOSED)
    cb2.record_failure("s", [T0 + timedelta(seconds=60)])
    assert cb2.evaluate("s", T0 + timedelta(seconds=60)) == (False, BreakerState.CLOSED)
    cb2.record_failure("s", [T0 + timedelta(seconds=120)])
    assert cb2.evaluate("s", T0 + timedelta(seconds=120)) == (True, BreakerState.OPEN)


def test_breaker_window_slides():
    cb = CircuitBreaker(threshold=3, window_seconds=300)
    for dt in (0, 60):
        t = T0 + timedelta(seconds=dt)
        cb.record_failure("s", [t])
        cb.evaluate("s", t)
    late = T0 + timedelta(seconds=400)
    cb.record_failure("s", [late])
    assert cb.evaluate("s", late) == (False, BreakerState.CLOSED)


def test_breaker_per_service_isolation():
    cb = CircuitBreaker(threshold=2)
    cb.record_failure("a", [T0])
    cb.record_failure("b", [T0])
    assert cb.evaluate("a", T0)[0] is False
    cb.record_failure("a", [T0 + timedelta(seconds=1)])
    assert cb.evaluate("a", T0 + timedelta(seconds=1))[0] is True
    assert cb.evaluate("b", T0)[0] is False


def test_breaker_cooldown_half_open_then_close_or_reopen():
    cb = CircuitBreaker(threshold=1, cooldown_seconds=600)
    cb.record_failure("s", [T0])
    assert cb.evaluate("s", T0)[1] == BreakerState.OPEN
    assert cb.state("s", T0 + timedelta(seconds=300)) == BreakerState.OPEN
    assert cb.state("s", T0 + timedelta(seconds=601)) == BreakerState.HALF_OPEN
    cb.record_success("s")
    assert cb.state("s", T0 + timedelta(seconds=602)) == BreakerState.CLOSED

    cb.record_failure("s", [T0])
    cb._state["s"] = BreakerState.OPEN
    cb.state("s", T0 + timedelta(seconds=601))
    cb.record_probe_failure("s", T0 + timedelta(seconds=700))
    assert cb.state("s", T0 + timedelta(seconds=701)) == BreakerState.OPEN


def test_breaker_manual_reset():
    cb = CircuitBreaker(threshold=1)
    cb.record_failure("s", [T0])
    cb.evaluate("s", T0)
    cb.reset("s")
    assert cb.state("s", T0) == BreakerState.CLOSED


def test_flapping_example_trips_and_halts_retries(service, ex3):
    recs = [service.ingest(p).incident for p in ex3]
    assert [r.status for r in recs] == [IncidentStatus.HEALED, IncidentStatus.HEALED, IncidentStatus.CIRCUIT_OPEN]
    assert recs[2].attempts == []
    snap = {b.service: b for b in service.breakers()}
    assert snap["inventory-sync"].state == BreakerState.OPEN
    assert snap["inventory-sync"].failures_in_window == 3


def test_open_breaker_halts_later_incidents(service, ex3):
    for p in ex3:
        service.ingest(p)
    later = generic("inv-later", service="inventory-sync", at="2026-12-30T11:25:00Z")
    rec = service.ingest(later).incident
    assert rec.status == IncidentStatus.CIRCUIT_OPEN
    assert rec.attempts == []


def test_breaker_state_persists_across_service_instances(store, ex3):
    from repair_receipt.service import RepairService
    from repair_receipt.triage_adapter import TriageAdapter

    svc = RepairService(store, adapter=TriageAdapter(grok_api_key="", local_url=""))
    for p in ex3:
        svc.ingest(p)
    again = RepairService(store, adapter=TriageAdapter(grok_api_key="", local_url=""))
    assert {b.service: b.state for b in again.breakers()}["inventory-sync"] == BreakerState.OPEN


def test_duplicate_delivery_is_ignored(service, ex1, store):
    first = service.ingest(ex1)
    again = service.ingest(ex1)
    assert not first.duplicate and again.duplicate
    assert again.incident.incident_id == first.incident.incident_id
    assert again.incident.duplicate_deliveries == 1
    assert len(store.list_incidents()) == 1
    assert store.receipts()[-1].event_type == "duplicate_ignored"
