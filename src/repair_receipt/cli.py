"""Command line interface: repair-receipt demo | ingest | verify-receipts | serve."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from repair_receipt.models import RollbackDecision
from repair_receipt.receipts import IntegrityError, Store
from repair_receipt.service import DecisionConflict, NotFound, RepairService
from repair_receipt.triage_adapter import TriageAdapter
from repair_receipt.webhooks import WebhookError


def _db_default() -> str:
    return os.environ.get("REPAIR_RECEIPT_DB", "repair_receipt.sqlite")


def _examples_default() -> Path:
    here = Path(__file__).resolve()
    for parent in [Path.cwd(), *here.parents]:
        cand = parent / "examples"
        if (cand / "01_transient_timeout.json").exists():
            return cand
    return Path.cwd() / "examples"


def _service(db: str) -> tuple[Store, RepairService]:
    store = Store(db)
    return store, RepairService(store, adapter=TriageAdapter())


def _load(path: Path) -> list:
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, list) else [data]


def _print_incident(rec, duplicate: bool = False) -> None:
    tag = " (duplicate delivery ignored)" if duplicate else ""
    print(f"  {rec.incident_id} [{rec.source}] {rec.service}: {rec.error_type} -> {rec.status.value}{tag}")
    if rec.policy_reason:
        print(f"    policy: {rec.policy_reason}")
    for a in rec.attempts:
        outcome = "ok" if a.ok else f"failed ({a.error_type})"
        print(f"    retry #{a.attempt} key={a.idempotency_key}: {outcome}")
    if rec.eval:
        for c in rec.eval.checks:
            print(f"    eval {'PASS' if c.passed else 'FAIL'} {c.name}: observed {json.dumps(c.observed)}, expected {c.expected}")
        print(f"    eval verdict: {rec.eval.summary}")
    if rec.rollback_proposal and rec.status.value == "AWAITING_ROLLBACK_APPROVAL":
        p = rec.rollback_proposal
        print(f"    rollback proposed: {p.from_release} -> {p.to_release}; waiting for a person")
    if rec.triage:
        print(f"    triage ({rec.triage.provider}): {rec.triage.summary} {rec.triage.runbook_rationale}")


def cmd_ingest(args: argparse.Namespace) -> int:
    path = Path(args.path)
    files = sorted(p for p in path.iterdir() if p.suffix == ".json") if path.is_dir() else [path]
    if not files:
        print(f"no JSON files found at {path}", file=sys.stderr)
        return 2
    store, svc = _service(args.db)
    out = []
    try:
        for f in files:
            for payload in _load(f):
                try:
                    res = svc.ingest(payload)
                except IntegrityError as exc:
                    print(f"{f.name}: {exc}", file=sys.stderr)
                    return 4
                except WebhookError as exc:
                    print(f"{f.name}: rejected: {exc}", file=sys.stderr)
                    return 2
                out.append(res.model_dump(mode="json"))
                if not args.json:
                    print(f"{f.name}:")
                    _print_incident(res.incident, res.duplicate)
        if args.json:
            print(json.dumps(out, indent=2))
    finally:
        store.close()
    return 0


def cmd_decide(args: argparse.Namespace) -> int:
    store, svc = _service(args.db)
    try:
        rec = svc.decide(args.incident_id, RollbackDecision(decision=args.decision, operator_id=args.operator, rationale=args.rationale))
    except NotFound:
        print(f"unknown incident {args.incident_id}", file=sys.stderr)
        return 2
    except IntegrityError as exc:
        print(f"{exc}", file=sys.stderr)
        return 4
    except DecisionConflict as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 3
    finally:
        store.close()
    print(f"{rec.incident_id}: {rec.status.value} ({args.decision} by {args.operator})")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    store = Store(args.db)
    try:
        v = store.verify_chain()
    finally:
        store.close()
    if args.json:
        print(json.dumps(v.model_dump(mode="json"), indent=2))
    else:
        print(f"receipt chain: {'OK' if v.ok else 'BROKEN'} ({v.entries} receipts) {v.detail}")
    return 0 if v.ok else 1


def cmd_demo(args: argparse.Namespace) -> int:
    examples = Path(args.examples) if args.examples else _examples_default()
    db = Path(args.db)
    if db.exists() and not args.keep:
        db.unlink()
    store, svc = _service(str(db))
    print("Repair Receipt demo: three synthetic staging incidents")
    print(f"database: {db}")
    results = {}
    try:
        files = sorted(p for p in examples.glob("*.json"))
        if len(files) < 3:
            print(f"expected 3 example files in {examples}", file=sys.stderr)
            return 2
        for i, f in enumerate(files, 1):
            print(f"\n[{i}] {f.name}")
            for payload in _load(f):
                res = svc.ingest(payload)
                _print_incident(res.incident, res.duplicate)
                results[f.name] = res.incident

        print("\n[duplicate] redelivering 01_transient_timeout.json")
        first = files[0]
        for payload in _load(first):
            res = svc.ingest(payload)
            _print_incident(res.incident, res.duplicate)

        waiting = [r for r in store.list_incidents() if r.status.value == "AWAITING_ROLLBACK_APPROVAL"]
        print("\n[human] rollback decisions")
        for rec in waiting:
            decided = svc.decide(
                rec.incident_id,
                RollbackDecision(decision="approve", operator_id="oncall-demo", rationale="Eval gate failed on p99 and 5xx; restore previous release"),
            )
            p = decided.rollback_proposal
            print(f"  {decided.incident_id} {decided.service}: approved by oncall-demo -> {decided.status.value} ({p.from_release} -> {p.to_release})")
            try:
                svc.decide(rec.incident_id, RollbackDecision(decision="approve", operator_id="oncall-demo"))
                print("  GUARD FAILED: second decision accepted")
                return 1
            except DecisionConflict as exc:
                print(f"  guard: second decision refused ({exc})")
        healed = [r for r in store.list_incidents() if r.status.value == "HEALED"]
        for rec in healed:
            try:
                svc.decide(rec.incident_id, RollbackDecision(decision="approve", operator_id="oncall-demo"))
                print("  GUARD FAILED: healed incident rolled back")
                return 1
            except DecisionConflict as exc:
                print(f"  guard: {exc}")

        print("\n[breakers]")
        for b in svc.breakers():
            print(f"  {b.service}: {b.state.value} ({b.failures_in_window} failures in {b.window_seconds}s window, threshold {b.threshold})")

        print("\n[receipts]")
        for r in store.receipts():
            print(f"  #{r.seq:02d} {r.event_type:<20} {r.incident_id} hash={r.entry_hash[:12]} sig={r.signature[:12]}")
        v = store.verify_chain()
        print(f"  verify: {'OK' if v.ok else 'BROKEN'} ({v.entries} receipts) {v.detail}")

        statuses = {r.service: r.status.value for r in store.list_incidents()}
        expect = {"checkout-api": "HEALED", "billing-worker": "ROLLED_BACK", "inventory-sync": "CIRCUIT_OPEN"}
        ok = v.ok and all(statuses.get(k) == val for k, val in expect.items())
        print("\nsummary: " + ", ".join(f"{k}={statuses.get(k)}" for k in expect))
        print("DEMO " + ("PASSED" if ok else "FAILED"))
        return 0 if ok else 1
    finally:
        store.close()


def cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    os.environ["REPAIR_RECEIPT_DB"] = args.db
    uvicorn.run("repair_receipt.api:app", host=args.host, port=args.port, log_level="info")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="repair-receipt", description="Bounded incident recovery with human-approved rollback and signed receipts.")
    sub = p.add_subparsers(dest="command", required=True)

    demo = sub.add_parser("demo", help="run the three bundled scenarios end to end")
    demo.add_argument("--examples", default=None)
    demo.add_argument("--db", default="demo_repair_receipt.sqlite")
    demo.add_argument("--keep", action="store_true", help="do not delete an existing demo database")
    demo.set_defaults(func=cmd_demo)

    ing = sub.add_parser("ingest", help="ingest one JSON webhook file or a directory of them")
    ing.add_argument("path", nargs="?", default="examples")
    ing.add_argument("--db", default=_db_default())
    ing.add_argument("--json", action="store_true")
    ing.set_defaults(func=cmd_ingest)

    dec = sub.add_parser("decide", help="record a human rollback decision")
    dec.add_argument("incident_id")
    dec.add_argument("decision", choices=["approve", "reject"])
    dec.add_argument("--operator", required=True)
    dec.add_argument("--rationale", default="")
    dec.add_argument("--db", default=_db_default())
    dec.set_defaults(func=cmd_decide)

    ver = sub.add_parser("verify-receipts", help="verify receipt signatures and the hash chain")
    ver.add_argument("--db", default=_db_default())
    ver.add_argument("--json", action="store_true")
    ver.set_defaults(func=cmd_verify)

    srv = sub.add_parser("serve", help="start the FastAPI server")
    srv.add_argument("--host", default="127.0.0.1")
    srv.add_argument("--port", type=int, default=8000)
    srv.add_argument("--db", default=_db_default())
    srv.set_defaults(func=cmd_serve)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
