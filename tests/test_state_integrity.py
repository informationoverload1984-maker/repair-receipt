import json
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from conftest import generic
from repair_receipt.api import create_app
from repair_receipt.cli import main
from repair_receipt.models import BreakerState, IncidentStatus, RollbackDecision
from repair_receipt.receipts import IntegrityError
from repair_receipt.service import RepairService
from repair_receipt.state_machine import CircuitBreaker

APPROVE = {"decision": "approve", "operator_id": "op-7", "rationale": "checked metrics"}
T0 = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)


def close_breaker_directly(store, invalid=False):
    row = store.conn.execute("SELECT value FROM kv WHERE name = 'breaker'").fetchone()
    value = json.loads(row["value"])
    assert value["state"]["inventory-sync"] == "OPEN"
    value["state"]["inventory-sync"] = "CLOSED"
    value["failures"]["inventory-sync"] = []
    store.conn.execute(
        "UPDATE kv SET value = ? WHERE name = 'breaker'",
        ("not-json" if invalid else json.dumps(value),),
    )


def flip_incident(store, incident_id, body_too=True):
    row = store.conn.execute("SELECT body FROM incidents WHERE incident_id = ?", (incident_id,)).fetchone()
    body = json.loads(row["body"])
    if body_too:
        body["status"] = "AWAITING_ROLLBACK_APPROVAL"
        body["decision"] = None
        inc = body["incident"]
        if body.get("rollback_proposal") is None:
            body["rollback_proposal"] = {
                "incident_id": incident_id,
                "service": inc["service"],
                "from_release": inc.get("release"),
                "to_release": inc.get("previous_release"),
                "reason": "forged",
                "failed_checks": [],
            }
    store.conn.execute(
        "UPDATE incidents SET status = 'AWAITING_ROLLBACK_APPROVAL', body = ? WHERE incident_id = ?",
        (json.dumps(body), incident_id),
    )


def test_every_state_write_is_signed(service, store, ex1, ex2):
    first = service.ingest(ex1).incident
    service.ingest(ex1)
    second = service.ingest(ex2).incident
    service.decide(second.incident_id, RollbackDecision(**APPROVE))

    def states(iid):
        return [e for e in store.receipts(iid) if e.event_type == "incident_state"]

    assert [e.payload["status"] for e in states(first.incident_id)] == ["HEALED", "HEALED"]
    assert [e.payload["status"] for e in states(second.incident_id)] == ["AWAITING_ROLLBACK_APPROVAL", "ROLLED_BACK"]
    breaker = [e for e in store.receipts() if e.event_type == "kv_state"]
    assert len(breaker) == 2
    assert all(len(e.payload["state_hash"]) == 64 for e in breaker)
    assert store.verify_chain().ok


@pytest.mark.parametrize("invalid", [False, True])
def test_breaker_kv_mutation_detected_and_blocks_ingest(client, ex3, invalid):
    for p in ex3:
        client.post("/webhooks/incident", json=p)
    store = client.app_store
    close_breaker_directly(store, invalid=invalid)
    before = len(store.receipts())

    v = client.get("/receipts/verify").json()
    assert v["ok"] is False

    r = client.post("/webhooks/incident", json=generic("inv-next", service="inventory-sync", at="2026-12-30T11:24:00Z"))
    assert r.status_code == 409
    assert "tamper detected" in r.json()["detail"]
    assert client.post("/webhooks/incident", json=ex3[0]).status_code == 409
    assert client.get("/circuit-breakers").status_code == 409
    assert len(store.receipts()) == before
    assert len(store.list_incidents()) == 3
    assert client.get("/receipts/verify").json()["ok"] is False


def test_restart_does_not_accept_tampered_breaker(tmp_path, ex3):
    db = str(tmp_path / "restart.sqlite")
    app = create_app(db)
    with TestClient(app) as c:
        for p in ex3:
            c.post("/webhooks/incident", json=p)
        close_breaker_directly(app.state.store)
        app.state.store.close()
    again = create_app(db)
    with TestClient(again) as c:
        r = c.post("/webhooks/incident", json=generic("inv-next", service="inventory-sync", at="2026-12-30T11:24:00Z"))
        assert r.status_code == 409 and "circuit-breaker state" in r.json()["detail"]
        again.state.store.close()


@pytest.mark.parametrize("original", ["HEALED", "ROLLED_BACK"])
@pytest.mark.parametrize("body_too", [False, True])
def test_incident_status_mutation_detected_and_blocks_rollback(client, ex1, ex2, original, body_too):
    payload = ex1 if original == "HEALED" else ex2
    iid = client.post("/webhooks/incident", json=payload).json()["incident_id"]
    if original == "ROLLED_BACK":
        assert client.post(f"/incidents/{iid}/rollback-decision", json=APPROVE).json()["status"] == "ROLLED_BACK"
    store = client.app_store
    assert client.get(f"/incidents/{iid}").json()["status"] == original
    flip_incident(store, iid, body_too=body_too)
    before = len(store.receipts())

    v = client.get("/receipts/verify").json()
    assert v["ok"] is False and iid in v["detail"]

    for decision in ("approve", "reject"):
        r = client.post(f"/incidents/{iid}/rollback-decision", json={**APPROVE, "decision": decision})
        assert r.status_code == 409
        assert "tamper detected" in r.json()["detail"]
    assert len(store.receipts()) == before


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM incidents WHERE incident_id = 'INC-0001'",
        "DELETE FROM kv WHERE name = 'breaker'",
        "INSERT INTO incidents (incident_id, event_id, service, status, body) SELECT 'INC-0099', 'forged', service, status, body FROM incidents",
        "INSERT INTO kv (name, value) VALUES ('forged', '{}')",
        "UPDATE incidents SET service = 'another-service'",
    ],
)
def test_deleted_inserted_or_changed_state_is_detected(service, store, ex1, ex2, sql):
    rec = service.ingest(ex1).incident
    store.conn.execute(sql)
    assert store.verify_chain().ok is False
    with pytest.raises(IntegrityError, match="tamper detected"):
        service.ingest(ex2)
    with pytest.raises(IntegrityError, match="tamper detected"):
        service.decide(rec.incident_id, RollbackDecision(**APPROVE))
    with pytest.raises(IntegrityError, match="tamper detected"):
        store.save_incident(rec)
    assert store.verify_chain().ok is False


def test_cli_reports_tampering(tmp_path, examples_dir, capsys):
    from repair_receipt.receipts import Store

    db = tmp_path / "cli.sqlite"
    assert main(["demo", "--examples", str(examples_dir), "--db", str(db)]) == 0
    store = Store(db)
    close_breaker_directly(store)
    flip_incident(store, "INC-0001")
    store.close()
    capsys.readouterr()
    assert main(["verify-receipts", "--db", str(db)]) == 1
    assert main(["decide", "INC-0001", "approve", "--operator", "op-1", "--db", str(db)]) == 4
    assert main(["ingest", str(examples_dir / "02_bad_deploy_eval_fail.json"), "--db", str(db)]) == 4
    assert "tamper detected" in capsys.readouterr().err


@pytest.mark.parametrize("last,opens", [(300, True), (301, False)])
def test_breaker_window_includes_exactly_300_seconds(store, last, opens):
    cb = CircuitBreaker(threshold=3, window_seconds=300)
    for dt in (0, 150, last):
        t = T0 + timedelta(seconds=dt)
        cb.record_failure("svc", [t])
        halted, state = cb.evaluate("svc", t)
    assert halted is opens
    assert state == (BreakerState.OPEN if opens else BreakerState.CLOSED)

    svc = RepairService(store)
    recs = []
    for i, dt in enumerate((0, 150, last)):
        at = (T0 + timedelta(seconds=dt)).isoformat()
        recs.append(svc.ingest(generic(f"window-{i}", at=at)).incident)
    assert [r.status for r in recs[:2]] == [IncidentStatus.HEALED, IncidentStatus.HEALED]
    if opens:
        assert recs[2].status == IncidentStatus.CIRCUIT_OPEN
        assert recs[2].attempts == []
    else:
        assert recs[2].status == IncidentStatus.HEALED
    assert store.verify_chain().ok
