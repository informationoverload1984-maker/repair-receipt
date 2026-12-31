from repair_receipt.models import IncidentStatus
from repair_receipt.service import DecisionConflict

APPROVE = {"decision": "approve", "operator_id": "op-7", "rationale": "checked metrics"}


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"
    assert r.json()["triage"] == "offline_fallback"


def test_webhook_n8n_heals(client, ex1):
    r = client.post("/webhooks/incident", json=ex1)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "HEALED" and body["source"] == "n8n" and body["duplicate"] is False


def test_webhook_linear_waits_for_rollback(client, ex2):
    body = client.post("/webhooks/incident", json=ex2).json()
    assert body["status"] == "AWAITING_ROLLBACK_APPROVAL" and body["source"] == "linear"


def test_webhook_invalid_422(client):
    assert client.post("/webhooks/incident", json={"hello": "world"}).status_code == 422
    assert client.post("/webhooks/incident", json=[1, 2]).status_code == 422


def test_duplicate_webhook(client, ex1):
    client.post("/webhooks/incident", json=ex1)
    body = client.post("/webhooks/incident", json=ex1).json()
    assert body["duplicate"] is True
    assert len(client.get("/incidents").json()) == 1


def test_list_and_get_incidents(client, ex1, ex2):
    a = client.post("/webhooks/incident", json=ex1).json()["incident_id"]
    client.post("/webhooks/incident", json=ex2)
    assert len(client.get("/incidents").json()) == 2
    assert [i["service"] for i in client.get("/incidents", params={"status": "HEALED"}).json()] == ["checkout-api"]
    assert [i["service"] for i in client.get("/incidents", params={"service": "billing-worker"}).json()] == ["billing-worker"]
    assert client.get(f"/incidents/{a}").json()["incident_id"] == a
    assert client.get("/incidents/INC-9999").status_code == 404


def test_rollback_approve(client, ex2):
    iid = client.post("/webhooks/incident", json=ex2).json()["incident_id"]
    r = client.post(f"/incidents/{iid}/rollback-decision", json=APPROVE)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ROLLED_BACK"
    assert body["decision"]["operator_id"] == "op-7"
    assert body["rollback_eval"]["passed"] is True
    again = client.post(f"/incidents/{iid}/rollback-decision", json=APPROVE)
    assert again.status_code == 409


def test_rollback_reject(client, ex2):
    iid = client.post("/webhooks/incident", json=ex2).json()["incident_id"]
    r = client.post(f"/incidents/{iid}/rollback-decision", json={**APPROVE, "decision": "reject"})
    assert r.status_code == 200 and r.json()["status"] == "ROLLBACK_REJECTED"
    receipts = client.get("/receipts", params={"incident_id": iid}).json()
    assert receipts[-2]["event_type"] == "rollback_rejected"
    assert receipts[-2]["payload"]["rollback_executed"] is False
    assert receipts[-1]["event_type"] == "incident_state"
    assert receipts[-1]["payload"]["status"] == "ROLLBACK_REJECTED"


def test_rollback_on_healed_409(client, ex1):
    iid = client.post("/webhooks/incident", json=ex1).json()["incident_id"]
    assert client.post(f"/incidents/{iid}/rollback-decision", json=APPROVE).status_code == 409


def test_rollback_on_circuit_open_409(client, ex3):
    ids = [client.post("/webhooks/incident", json=p).json()["incident_id"] for p in ex3]
    assert client.post(f"/incidents/{ids[-1]}/rollback-decision", json=APPROVE).status_code == 409


def test_rollback_unknown_404(client):
    assert client.post("/incidents/INC-4242/rollback-decision", json=APPROVE).status_code == 404


def test_rollback_validation(client, ex2):
    iid = client.post("/webhooks/incident", json=ex2).json()["incident_id"]
    assert client.post(f"/incidents/{iid}/rollback-decision", json={"decision": "maybe", "operator_id": "x"}).status_code == 422
    assert client.post(f"/incidents/{iid}/rollback-decision", json={"decision": "approve", "operator_id": ""}).status_code == 422


def test_circuit_breakers_endpoint(client, ex3):
    for p in ex3:
        client.post("/webhooks/incident", json=p)
    rows = client.get("/circuit-breakers").json()
    inv = next(b for b in rows if b["service"] == "inventory-sync")
    assert inv["state"] == "OPEN" and inv["failures_in_window"] == 3


def test_receipts_and_verify(client, ex1, ex2):
    client.post("/webhooks/incident", json=ex1)
    client.post("/webhooks/incident", json=ex2)
    rs = client.get("/receipts").json()
    assert len(rs) >= 5 and all(r["signature"] for r in rs)
    v = client.get("/receipts/verify").json()
    assert v["ok"] is True and v["entries"] == len(rs)


def test_verify_detects_db_tamper(client, ex1):
    client.post("/webhooks/incident", json=ex1)
    conn = client.app_store.conn
    conn.execute("DROP TRIGGER receipts_no_update")
    conn.execute("UPDATE receipts SET payload = '{}' WHERE seq = 2")
    v = client.get("/receipts/verify").json()
    assert v["ok"] is False and v["broken_at"] == 2


def test_service_decision_errors(service, ex1):
    import pytest

    from repair_receipt.models import RollbackDecision
    from repair_receipt.service import NotFound

    rec = service.ingest(ex1).incident
    with pytest.raises(DecisionConflict):
        service.decide(rec.incident_id, RollbackDecision(decision="approve", operator_id="a"))
    with pytest.raises(NotFound):
        service.decide("INC-0000", RollbackDecision(decision="approve", operator_id="a"))
    assert rec.status == IncidentStatus.HEALED


def test_rollback_blocked_when_release_changed(service, ex2):
    from conftest import generic
    from repair_receipt.models import RollbackDecision

    rec = service.ingest(ex2).incident
    service.ingest(generic("newer", service="billing-worker", at="2026-12-30T10:30:00Z", release="billing-worker@4.3.1"))
    decided = service.decide(rec.incident_id, RollbackDecision(decision="approve", operator_id="op"))
    assert decided.status == IncidentStatus.ROLLBACK_FAILED


def test_failed_rollback_health_check(service, ex2):
    from repair_receipt.models import RollbackDecision

    ex2["data"]["incident"]["rollback_post_action"]["health_status"] = 503
    rec = service.ingest(ex2).incident
    decided = service.decide(rec.incident_id, RollbackDecision(decision="approve", operator_id="op"))
    assert decided.status == IncidentStatus.ROLLBACK_FAILED
