"""FastAPI application for Repair Receipt."""

from __future__ import annotations

import os
from typing import Any

from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from repair_receipt import __version__
from repair_receipt.models import RollbackDecision
from repair_receipt.receipts import IntegrityError, Store
from repair_receipt.service import DecisionConflict, NotFound, RepairService
from repair_receipt.triage_adapter import TriageAdapter
from repair_receipt.webhooks import WebhookError


def create_app(db_path: str | None = None, adapter: TriageAdapter | None = None) -> FastAPI:
    db = db_path or os.environ.get("REPAIR_RECEIPT_DB", "repair_receipt.sqlite")
    store = Store(db)
    service = RepairService(store, adapter=adapter)
    app = FastAPI(title="Repair Receipt", version=__version__)
    app.state.store = store
    app.state.service = service

    @app.exception_handler(IntegrityError)
    async def integrity_error(request: Request, exc: IntegrityError) -> JSONResponse:
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "version": __version__, "triage": "grok" if service.adapter.grok_api_key else ("local" if service.adapter.local_url else "offline_fallback")}

    @app.post("/webhooks/incident")
    def webhook(payload: Any = Body(...)) -> dict[str, Any]:
        try:
            result = service.ingest(payload)
        except WebhookError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"duplicate": result.duplicate, **result.incident.model_dump(mode="json")}

    @app.get("/incidents")
    def incidents(status: str | None = Query(None), service_name: str | None = Query(None, alias="service")) -> list[dict[str, Any]]:
        return [r.model_dump(mode="json") for r in store.list_incidents(status=status, service=service_name)]

    @app.get("/incidents/{incident_id}")
    def incident(incident_id: str) -> dict[str, Any]:
        rec = store.get_incident(incident_id)
        if rec is None:
            raise HTTPException(status_code=404, detail=f"unknown incident {incident_id}")
        return rec.model_dump(mode="json")

    @app.post("/incidents/{incident_id}/rollback-decision")
    def rollback_decision(incident_id: str, decision: RollbackDecision) -> dict[str, Any]:
        try:
            rec = service.decide(incident_id, decision)
        except NotFound as exc:
            raise HTTPException(status_code=404, detail=f"unknown incident {incident_id}") from exc
        except DecisionConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return rec.model_dump(mode="json")

    @app.get("/circuit-breakers")
    def breakers() -> list[dict[str, Any]]:
        return [b.model_dump(mode="json") for b in service.breakers()]

    @app.get("/receipts")
    def receipts(incident_id: str | None = Query(None)) -> list[dict[str, Any]]:
        return [r.model_dump(mode="json") for r in store.receipts(incident_id)]

    @app.get("/receipts/verify")
    def verify() -> dict[str, Any]:
        return store.verify_chain().model_dump(mode="json")

    return app


def __getattr__(name: str) -> Any:
    # Build the default app lazily so importing the module never creates a database file.
    if name == "app":
        return create_app()
    raise AttributeError(name)
