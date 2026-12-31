"""Deterministic post-action eval gate. No model is involved."""

from __future__ import annotations

from repair_receipt.models import EvalCheck, EvalVerdict, PostActionMetrics

LATENCY_BUDGET_MS = 500.0
ERROR_RATE_CEILING = 0.02


def run_eval_gate(
    metrics: PostActionMetrics | None,
    latency_budget_ms: float = LATENCY_BUDGET_MS,
    error_rate_ceiling: float = ERROR_RATE_CEILING,
) -> EvalVerdict:
    checks: list[EvalCheck] = []
    if metrics is None:
        checks.append(EvalCheck(name="metrics_present", observed=None, expected="post-action metrics reported", passed=False))
        return EvalVerdict(passed=False, checks=checks, summary="FAIL: no post-action metrics to check")

    checks.append(
        EvalCheck(name="http_health", observed=metrics.health_status, expected="health status 200", passed=metrics.health_status == 200)
    )
    checks.append(
        EvalCheck(
            name="latency_budget",
            observed=metrics.latency_p99_ms,
            expected=f"p99 latency <= {latency_budget_ms:g} ms",
            passed=metrics.latency_p99_ms is not None and metrics.latency_p99_ms <= latency_budget_ms,
        )
    )
    checks.append(
        EvalCheck(
            name="error_rate_ceiling",
            observed=metrics.error_rate,
            expected=f"error rate <= {error_rate_ceiling:g}",
            passed=metrics.error_rate is not None and metrics.error_rate <= error_rate_ceiling,
        )
    )
    checks.append(
        EvalCheck(name="schema_contract", observed=metrics.schema_ok, expected="schema contract holds (true)", passed=metrics.schema_ok is True)
    )
    checks.append(
        EvalCheck(name="zero_regressions", observed=list(metrics.regressions), expected="no regression assertions failed", passed=len(metrics.regressions) == 0)
    )
    failed = [c.name for c in checks if not c.passed]
    passed = not failed
    summary = "PASS: all post-action checks met" if passed else "FAIL: " + ", ".join(failed)
    return EvalVerdict(passed=passed, checks=checks, summary=summary)
