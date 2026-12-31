import pytest

from repair_receipt.eval_gate import run_eval_gate
from repair_receipt.models import IncidentStatus, PostActionMetrics

GOOD = dict(health_status=200, latency_p99_ms=200, error_rate=0.01, schema_ok=True, regressions=[])


def test_all_pass():
    v = run_eval_gate(PostActionMetrics(**GOOD))
    assert v.passed and len(v.checks) == 5 and v.failed_checks == []


@pytest.mark.parametrize(
    "change,check",
    [
        ({"health_status": 503}, "http_health"),
        ({"health_status": None}, "http_health"),
        ({"latency_p99_ms": 501}, "latency_budget"),
        ({"latency_p99_ms": None}, "latency_budget"),
        ({"error_rate": 0.021}, "error_rate_ceiling"),
        ({"schema_ok": False}, "schema_contract"),
        ({"schema_ok": None}, "schema_contract"),
        ({"regressions": ["checkout_total"]}, "zero_regressions"),
    ],
)
def test_each_check_can_fail(change, check):
    v = run_eval_gate(PostActionMetrics(**{**GOOD, **change}))
    assert not v.passed
    assert check in v.failed_checks
    assert check in v.summary


def test_boundaries_pass():
    assert run_eval_gate(PostActionMetrics(**{**GOOD, "latency_p99_ms": 500, "error_rate": 0.02})).passed


def test_missing_metrics_fail():
    v = run_eval_gate(None)
    assert not v.passed and v.checks[0].name == "metrics_present"


def test_bad_deploy_example_fails_gate_and_waits(service, ex2):
    rec = service.ingest(ex2).incident
    assert rec.status == IncidentStatus.AWAITING_ROLLBACK_APPROVAL
    assert set(rec.eval.failed_checks) == {"latency_budget", "error_rate_ceiling", "zero_regressions"}
    assert rec.rollback_proposal.to_release == "billing-worker@4.2.6"


def test_success_without_metrics_does_not_heal(service):
    from conftest import generic

    rec = service.ingest(generic("nm", post_action=None)).incident
    assert rec.status == IncidentStatus.AWAITING_ROLLBACK_APPROVAL
