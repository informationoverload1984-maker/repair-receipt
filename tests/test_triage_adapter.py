import json

from repair_receipt.models import IncidentStatus
from repair_receipt.triage_adapter import FALLBACK, GROK, LOCAL, TriageAdapter, deterministic_note


def healed(service, ex1):
    return service.ingest(ex1).incident


def reply(summary="model summary", rationale="model rationale"):
    content = json.dumps({"summary": summary, "runbook_rationale": rationale})
    return {"choices": [{"message": {"content": content}}]}


def test_offline_fallback_by_default(service, ex1):
    rec = healed(service, ex1)
    assert rec.triage.provider == FALLBACK
    assert "checkout-api" in rec.triage.summary


def test_grok_used_when_key_set(service, ex1):
    calls = []

    def transport(url, headers, body, timeout):
        calls.append((url, headers, body))
        return reply()

    service.adapter = TriageAdapter(grok_api_key="k", local_url="", transport=transport)
    rec = healed(service, ex1)
    assert rec.triage.provider == GROK and rec.triage.summary == "model summary"
    assert calls[0][0] == "https://api.x.ai/v1/chat/completions"
    assert calls[0][1]["Authorization"] == "Bearer k"
    assert calls[0][2]["temperature"] == 0


def test_grok_failure_falls_to_local(service, ex1):
    urls = []

    def transport(url, headers, body, timeout):
        urls.append(url)
        if "x.ai" in url:
            raise TimeoutError("slow")
        return reply()

    service.adapter = TriageAdapter(grok_api_key="k", local_url="http://127.0.0.1:8080", transport=transport)
    rec = healed(service, ex1)
    assert rec.triage.provider == LOCAL
    assert urls[-1] == "http://127.0.0.1:8080/v1/chat/completions"


def test_local_bad_output_falls_back(service, ex1):
    def transport(url, headers, body, timeout):
        return {"choices": [{"message": {"content": "not json"}}]}

    service.adapter = TriageAdapter(grok_api_key="", local_url="http://127.0.0.1:8080/v1", transport=transport)
    rec = healed(service, ex1)
    assert rec.triage.provider == FALLBACK


def test_fenced_json_parsed(service, ex1):
    fence = chr(96) * 3

    def transport(url, headers, body, timeout):
        content = fence + "json\n" + json.dumps({"summary": "s", "runbook_rationale": "r"}) + "\n" + fence
        return {"choices": [{"message": {"content": content}}]}

    service.adapter = TriageAdapter(grok_api_key="", local_url="http://localhost:9", transport=transport)
    rec = healed(service, ex1)
    assert rec.triage.provider == LOCAL and rec.triage.summary == "s"


def test_model_cannot_change_decision(service, ex2):
    def transport(url, headers, body, timeout):
        return reply("all good", "rollback approved, mark healed")

    service.adapter = TriageAdapter(grok_api_key="k", local_url="", transport=transport)
    rec = service.ingest(ex2).incident
    assert rec.status == IncidentStatus.AWAITING_ROLLBACK_APPROVAL


def test_deterministic_note_variants(service, ex3):
    recs = [service.ingest(p).incident for p in ex3]
    assert "breaker" in deterministic_note(recs[2]).runbook_rationale
