"""Parse n8n, Linear and generic incident webhook payloads into one normalised Incident."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from repair_receipt.models import FailureRecord, Incident, PostActionMetrics, RetryOutcome, parse_ts


class WebhookError(ValueError):
    """The payload could not be read as an incident."""


def _as_bool(v: Any, default: bool = False) -> bool:
    if v is None:
        return default
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    return str(v).strip().lower() in {"1", "true", "yes", "y"}


def _event_id(payload: dict[str, Any], given: Any) -> str:
    if given:
        return str(given)
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    return "evt-" + digest[:16]


def _build(fields: dict[str, Any], source: str, raw: dict[str, Any], external_ref: str | None = None) -> Incident:
    service = fields.get("service")
    error_type = fields.get("error_type") or fields.get("error")
    if not service or not isinstance(service, str):
        raise WebhookError("incident is missing 'service'")
    if not error_type or not isinstance(error_type, str):
        raise WebhookError("incident is missing 'error_type'")
    try:
        recent = [FailureRecord.model_validate(f if isinstance(f, dict) else {"at": f}) for f in fields.get("recent_failures") or []]
        outcomes = [RetryOutcome.model_validate(o) for o in fields.get("retry_outcomes") or []]
        post = PostActionMetrics.model_validate(fields["post_action"]) if fields.get("post_action") is not None else None
        rb = (
            PostActionMetrics.model_validate(fields["rollback_post_action"])
            if fields.get("rollback_post_action") is not None
            else None
        )
        occurred = parse_ts(fields.get("occurred_at") or fields.get("timestamp"))
    except (ValueError, TypeError) as exc:
        raise WebhookError(f"invalid incident field: {exc}") from exc
    return Incident(
        event_id=_event_id(raw, fields.get("event_id")),
        source=source,  # type: ignore[arg-type]
        service=service.strip(),
        error_type=error_type.strip().lower(),
        message=str(fields.get("message") or ""),
        idempotent=_as_bool(fields.get("idempotent"), default=False),
        operation=str(fields.get("operation") or ""),
        release=fields.get("release"),
        previous_release=fields.get("previous_release"),
        occurred_at=occurred,
        recent_failures=recent,
        retry_outcomes=outcomes,
        post_action=post,
        rollback_post_action=rb,
        external_ref=external_ref,
    )


def detect_source(payload: dict[str, Any]) -> str:
    src = str(payload.get("source") or "").lower()
    if src in {"n8n", "linear"}:
        return src
    if "type" in payload and isinstance(payload.get("data"), dict):
        return "linear"
    if any(k in payload for k in ("workflowId", "executionId", "workflow")) or isinstance(payload.get("body"), dict):
        return "n8n"
    return "generic"


def parse_webhook(payload: Any) -> Incident:
    """Accept an n8n item, a Linear webhook, or a flat generic incident object."""
    if not isinstance(payload, dict):
        raise WebhookError("webhook payload must be a JSON object")
    source = detect_source(payload)

    if source == "linear":
        data = payload.get("data")
        if not isinstance(data, dict):
            raise WebhookError("Linear payload is missing 'data'")
        fields = dict(data.get("incident") or {}) if isinstance(data.get("incident"), dict) else {}
        for k, v in data.items():
            if k != "incident" and k not in fields:
                fields[k] = v
        fields.setdefault("event_id", payload.get("webhookId") or data.get("id"))
        fields.setdefault("occurred_at", payload.get("createdAt") or data.get("createdAt"))
        fields.setdefault("message", data.get("title") or "")
        ref = data.get("identifier") or data.get("id")
        return _build(fields, "linear", payload, external_ref=str(ref) if ref else None)

    if source == "n8n":
        body = payload.get("body") if isinstance(payload.get("body"), dict) else payload
        fields = dict(body.get("incident") or {}) if isinstance(body.get("incident"), dict) else dict(body)
        if isinstance(body.get("incident"), dict):
            for k, v in body.items():
                if k != "incident" and k not in fields:
                    fields[k] = v
        fields.setdefault("event_id", body.get("event_id") or payload.get("executionId"))
        return _build(fields, "n8n", payload)

    fields = dict(payload.get("incident") or {}) if isinstance(payload.get("incident"), dict) else dict(payload)
    return _build(fields, "generic", payload)
