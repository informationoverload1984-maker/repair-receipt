import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

EXAMPLES = ROOT / "examples"


def load(name: str):
    return json.loads((EXAMPLES / name).read_text(encoding="utf-8"))


@pytest.fixture
def examples_dir() -> Path:
    return EXAMPLES


@pytest.fixture
def store(tmp_path):
    from repair_receipt.receipts import Store

    s = Store(tmp_path / "test.sqlite", key="test-key")
    yield s
    s.close()


@pytest.fixture
def service(store):
    from repair_receipt.service import RepairService
    from repair_receipt.triage_adapter import TriageAdapter

    return RepairService(store, adapter=TriageAdapter(grok_api_key="", local_url=""))


@pytest.fixture
def client(tmp_path):
    from fastapi.testclient import TestClient

    from repair_receipt.api import create_app
    from repair_receipt.triage_adapter import TriageAdapter

    app = create_app(str(tmp_path / "api.sqlite"), adapter=TriageAdapter(grok_api_key="", local_url=""))
    with TestClient(app) as c:
        c.app_store = app.state.store
        yield c


@pytest.fixture
def ex1():
    return load("01_transient_timeout.json")


@pytest.fixture
def ex2():
    return load("02_bad_deploy_eval_fail.json")


@pytest.fixture
def ex3():
    return load("03_flapping_circuit_breaker.json")


def generic(event_id: str, service: str = "svc", error_type: str = "timeout", at: str = "2026-12-30T12:00:00Z", **kw):
    base = {
        "event_id": event_id,
        "service": service,
        "error_type": error_type,
        "idempotent": True,
        "occurred_at": at,
        "release": "svc@2",
        "previous_release": "svc@1",
        "retry_outcomes": [{"attempt": 1, "ok": True, "status_code": 200}],
        "post_action": {"health_status": 200, "latency_p99_ms": 100, "error_rate": 0.0, "schema_ok": True, "regressions": []},
    }
    base.update(kw)
    return base
