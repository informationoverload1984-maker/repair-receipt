"""Bounded safe auto-retry policy and a per-service sliding-window circuit breaker."""

from __future__ import annotations

from datetime import datetime, timedelta

from repair_receipt.models import BreakerState, CircuitBreakerSnapshot, Incident, RetryAttempt, RetryOutcome

MAX_SAFE_RETRIES = 2

TRANSIENT_ERRORS = frozenset(
    {"timeout", "upstream_timeout", "connection_reset", "http_502", "http_503", "http_504", "http_429", "502", "503", "504", "429"}
)
NEVER_RETRY_ERRORS = frozenset(
    {"schema_migration", "schema_drift", "destructive", "data_loss", "drop_table", "delete", "migration_failed"}
)


def retry_allowed(incident: Incident) -> tuple[bool, str]:
    """Automatic retries only for transient errors on idempotent operations."""
    if incident.error_type in NEVER_RETRY_ERRORS:
        return False, f"'{incident.error_type}' is destructive or schema-changing; never retried automatically"
    if not incident.idempotent:
        return False, "operation is not marked idempotent; automatic retry refused"
    if incident.error_type not in TRANSIENT_ERRORS:
        return False, f"'{incident.error_type}' is not a transient error; automatic retry refused"
    return True, f"'{incident.error_type}' is transient and the operation is idempotent"


def operation_idempotency_key(incident: Incident) -> str:
    """One stable idempotency key per logical operation, reused by every retry attempt.

    If an attempt is applied by the server but the caller times out before seeing the ack,
    the retry carries the same key, so the server treats it as a replay instead of applying
    the operation twice. The attempt number is recorded separately on each RetryAttempt.
    """
    return f"{incident.event_id}:retry"


def plan_retries(incident: Incident, max_retries: int = MAX_SAFE_RETRIES) -> list[RetryAttempt]:
    """Run up to max_retries attempts, stopping at the first success. Outcomes come from the payload.

    Every attempt carries the same idempotency key (see operation_idempotency_key).
    """
    outcomes: dict[int, RetryOutcome] = {o.attempt: o for o in incident.retry_outcomes}
    attempts: list[RetryAttempt] = []
    for n in range(1, max_retries + 1):
        o = outcomes.get(n)
        ok = bool(o.ok) if o else False
        attempts.append(
            RetryAttempt(
                attempt=n,
                idempotency_key=operation_idempotency_key(incident),
                ok=ok,
                status_code=o.status_code if o else None,
                error_type=(o.error_type if o else None) or (None if ok else incident.error_type),
            )
        )
        if ok:
            break
    return attempts


class CircuitBreaker:
    """Sliding-window breaker per service.

    CLOSED: normal. OPEN: too many failures in the window, automated retries halted.
    After the cooldown, OPEN becomes HALF_OPEN and one incident may be retried; a heal
    closes the breaker, a failure opens it again.
    """

    def __init__(self, threshold: int = 3, window_seconds: int = 300, cooldown_seconds: int = 600) -> None:
        self.threshold = threshold
        self.window_seconds = window_seconds
        self.cooldown_seconds = cooldown_seconds
        self._failures: dict[str, list[datetime]] = {}
        self._state: dict[str, BreakerState] = {}
        self._opened_at: dict[str, datetime] = {}
        self._last_seen: dict[str, datetime] = {}

    def _clock(self, service: str, now: datetime) -> datetime:
        seen = self._last_seen.get(service)
        return seen if seen else now

    def _see(self, service: str, t: datetime) -> None:
        seen = self._last_seen.get(service)
        if seen is None or t > seen:
            self._last_seen[service] = t

    def _in_window(self, service: str, now: datetime) -> list[datetime]:
        start = now - timedelta(seconds=self.window_seconds)
        kept = [t for t in self._failures.get(service, []) if start <= t <= now + timedelta(seconds=1)]
        self._failures[service] = kept
        return kept

    def state(self, service: str, now: datetime) -> BreakerState:
        st = self._state.get(service, BreakerState.CLOSED)
        opened = self._opened_at.get(service)
        if st == BreakerState.OPEN and opened and now - opened >= timedelta(seconds=self.cooldown_seconds):
            st = BreakerState.HALF_OPEN
            self._state[service] = st
        return st

    def record_failure(self, service: str, times: list[datetime]) -> None:
        bucket = self._failures.setdefault(service, [])
        for t in times:
            self._see(service, t)
            if t not in bucket:
                bucket.append(t)

    def evaluate(self, service: str, now: datetime) -> tuple[bool, BreakerState]:
        """Call after recording this incident's failure. Returns (halt_automation, state)."""
        st = self.state(service, now)
        if st == BreakerState.OPEN:
            return True, st
        if st == BreakerState.HALF_OPEN:
            return False, st
        count = len(self._in_window(service, now))
        if count >= self.threshold:
            self._state[service] = BreakerState.OPEN
            self._opened_at[service] = now
            return True, BreakerState.OPEN
        return False, BreakerState.CLOSED

    def record_success(self, service: str) -> None:
        if self._state.get(service) in {BreakerState.HALF_OPEN, BreakerState.OPEN}:
            self._state[service] = BreakerState.CLOSED
            self._opened_at.pop(service, None)
            self._failures[service] = []

    def record_probe_failure(self, service: str, now: datetime) -> None:
        if self._state.get(service) == BreakerState.HALF_OPEN:
            self._state[service] = BreakerState.OPEN
            self._opened_at[service] = now

    def reset(self, service: str) -> None:
        self._state[service] = BreakerState.CLOSED
        self._opened_at.pop(service, None)
        self._failures[service] = []

    def snapshot(self, now: datetime) -> list[CircuitBreakerSnapshot]:
        services = sorted(set(self._failures) | set(self._state))
        return [
            CircuitBreakerSnapshot(
                service=s,
                state=self.state(s, self._clock(s, now)),
                failures_in_window=len(self._in_window(s, self._clock(s, now))),
                threshold=self.threshold,
                window_seconds=self.window_seconds,
                opened_at=self._opened_at.get(s),
                cooldown_seconds=self.cooldown_seconds,
            )
            for s in services
        ]

    # persistence helpers
    def dump(self) -> dict:
        return {
            "failures": {s: [t.isoformat() for t in ts] for s, ts in self._failures.items()},
            "state": {s: st.value for s, st in self._state.items()},
            "opened_at": {s: t.isoformat() for s, t in self._opened_at.items()},
            "last_seen": {s: t.isoformat() for s, t in self._last_seen.items()},
        }

    def load(self, data: dict) -> None:
        self._failures = {s: [datetime.fromisoformat(t) for t in ts] for s, ts in data.get("failures", {}).items()}
        self._state = {s: BreakerState(v) for s, v in data.get("state", {}).items()}
        self._opened_at = {s: datetime.fromisoformat(t) for s, t in data.get("opened_at", {}).items()}
        self._last_seen = {s: datetime.fromisoformat(t) for s, t in data.get("last_seen", {}).items()}
