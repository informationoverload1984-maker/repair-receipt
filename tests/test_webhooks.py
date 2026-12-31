import pytest

from conftest import generic
from repair_receipt.webhooks import WebhookError, detect_source, parse_webhook


def test_n8n_shape(ex1):
    inc = parse_webhook(ex1)
    assert inc.source == "n8n"
    assert inc.event_id == "evt-checkout-7f3a"
    assert inc.service == "checkout-api"
    assert inc.error_type == "timeout"
    assert inc.idempotent is True
    assert len(inc.retry_outcomes) == 2


def test_linear_shape(ex2):
    inc = parse_webhook(ex2)
    assert inc.source == "linear"
    assert inc.event_id == "evt-billing-91be"
    assert inc.service == "billing-worker"
    assert inc.external_ref == "STG-118"
    assert inc.post_action.latency_p99_ms == 1840


def test_linear_fields_on_data():
    payload = {"type": "Issue", "action": "create", "data": {"id": "abc", "identifier": "STG-1", "service": "svc", "error_type": "HTTP_503", "idempotent": "true"}}
    inc = parse_webhook(payload)
    assert inc.source == "linear"
    assert inc.event_id == "abc"
    assert inc.error_type == "http_503"
    assert inc.idempotent is True


def test_n8n_flat_body():
    payload = {"workflowId": "w", "body": {"event_id": "e1", "service": "svc", "error_type": "timeout"}}
    inc = parse_webhook(payload)
    assert inc.source == "n8n" and inc.event_id == "e1"


def test_generic_and_generated_event_id():
    p = generic("x")
    del p["event_id"]
    inc = parse_webhook(p)
    assert inc.source == "generic"
    assert inc.event_id.startswith("evt-")
    assert parse_webhook(p).event_id == inc.event_id


def test_detect_source():
    assert detect_source({"source": "linear"}) == "linear"
    assert detect_source({"executionId": "1"}) == "n8n"


@pytest.mark.parametrize("bad", [[], "text", {}, {"service": "svc"}, {"error_type": "timeout"}, {"type": "Issue"}, {"service": "s", "error_type": "timeout", "occurred_at": "not-a-date"}])
def test_invalid_payloads(bad):
    with pytest.raises(WebhookError):
        parse_webhook(bad)
