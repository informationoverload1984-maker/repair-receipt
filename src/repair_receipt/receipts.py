"""SQLite store: incidents, breaker state, and an append-only receipt log.

Each receipt carries prev_hash and entry_hash (SHA-256 hash chain) plus an
HMAC-SHA256 signature over entry_hash. A signed head record lets verification
notice a deleted tail. Triggers refuse UPDATE and DELETE on the receipt table.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from repair_receipt.models import ChainVerification, IncidentRecord, ReceiptEntry

GENESIS_HASH = "0" * 64
DEFAULT_DEMO_KEY = "repair-receipt-local-demo-key"

SCHEMA = """
CREATE TABLE IF NOT EXISTS receipts (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    event_type TEXT NOT NULL,
    incident_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    signature TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS receipts_no_update BEFORE UPDATE ON receipts
BEGIN SELECT RAISE(ABORT, 'receipt log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS receipts_no_delete BEFORE DELETE ON receipts
BEGIN SELECT RAISE(ABORT, 'receipt log is append-only'); END;
CREATE TABLE IF NOT EXISTS chain_head (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    seq INTEGER NOT NULL,
    entry_hash TEXT NOT NULL,
    signature TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS incidents (
    incident_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    service TEXT NOT NULL,
    status TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS kv (
    name TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def canonical(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def compute_hash(seq: int, ts: str, event_type: str, incident_id: str, payload: dict[str, Any], prev_hash: str) -> str:
    material = canonical(
        {"seq": seq, "ts": ts, "event_type": event_type, "incident_id": incident_id, "payload": payload, "prev_hash": prev_hash}
    )
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def sign(key: bytes, message: str) -> str:
    return hmac.new(key, message.encode("utf-8"), hashlib.sha256).hexdigest()


INCIDENT_STATE = "incident_state"
KV_STATE = "kv_state"


def state_hash(kind: str, state: Any) -> str:
    material = canonical({"kind": kind, "state": state})
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def incident_state_hash(row: sqlite3.Row) -> str:
    return state_hash(
        "incident",
        {
            "incident_id": row["incident_id"],
            "event_id": row["event_id"],
            "service": row["service"],
            "status": row["status"],
            "body": json.loads(row["body"]),
        },
    )


class IntegrityError(Exception):
    """Stored state or the receipt chain failed its integrity check."""


def load_key(key: str | bytes | None = None) -> bytes:
    if key is None:
        key = os.environ.get("REPAIR_RECEIPT_HMAC_KEY") or DEFAULT_DEMO_KEY
    return key.encode("utf-8") if isinstance(key, str) else key


class Store:
    def __init__(self, path: str | Path, key: str | bytes | None = None) -> None:
        self.path = str(path)
        self.key = load_key(key)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    # ----- receipts -----

    def _head_sig(self, seq: int, entry_hash: str) -> str:
        return sign(self.key, f"head:{seq}:{entry_hash}")

    @contextmanager
    def _transaction(self):
        if self.conn.in_transaction:
            yield
            return
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.conn.execute("COMMIT")
        except BaseException:
            if self.conn.in_transaction:
                self.conn.execute("ROLLBACK")
            raise

    def append(self, event_type: str, incident_id: str, payload: dict[str, Any]) -> ReceiptEntry:
        cur = self.conn.cursor()
        with self._transaction():
            row = cur.execute("SELECT seq, entry_hash FROM receipts ORDER BY seq DESC LIMIT 1").fetchone()
            prev_hash = row["entry_hash"] if row else GENESIS_HASH
            seq = (row["seq"] + 1) if row else 1
            ts = utc_now()
            entry_hash = compute_hash(seq, ts, event_type, incident_id, payload, prev_hash)
            signature = sign(self.key, entry_hash)
            cur.execute(
                "INSERT INTO receipts (seq, ts, event_type, incident_id, payload, prev_hash, entry_hash, signature) VALUES (?,?,?,?,?,?,?,?)",
                (seq, ts, event_type, incident_id, canonical(payload), prev_hash, entry_hash, signature),
            )
            cur.execute(
                "INSERT INTO chain_head (id, seq, entry_hash, signature) VALUES (1, ?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET seq = excluded.seq, entry_hash = excluded.entry_hash, signature = excluded.signature",
                (seq, entry_hash, self._head_sig(seq, entry_hash)),
            )
        return ReceiptEntry(
            seq=seq, ts=ts, event_type=event_type, incident_id=incident_id, payload=payload,
            prev_hash=prev_hash, entry_hash=entry_hash, signature=signature,
        )

    def receipts(self, incident_id: str | None = None) -> list[ReceiptEntry]:
        rows = self.conn.execute("SELECT * FROM receipts ORDER BY seq").fetchall()
        out = []
        for r in rows:
            if incident_id and r["incident_id"] != incident_id:
                continue
            out.append(
                ReceiptEntry(
                    seq=r["seq"], ts=r["ts"], event_type=r["event_type"], incident_id=r["incident_id"],
                    payload=json.loads(r["payload"]), prev_hash=r["prev_hash"], entry_hash=r["entry_hash"], signature=r["signature"],
                )
            )
        return out

    def verify_chain(self) -> ChainVerification:
        try:
            return self._verify_chain()
        except (ValueError, TypeError, KeyError, AttributeError, IndexError) as exc:
            return ChainVerification(ok=False, entries=0, head_hash=GENESIS_HASH, detail=f"stored data is unreadable: {type(exc).__name__}")

    def assert_integrity(self) -> None:
        v = self.verify_chain()
        if not v.ok:
            raise IntegrityError(f"tamper detected: {v.detail}")

    def _verify_state(self, entries: list[ReceiptEntry], base: ChainVerification) -> ChainVerification:
        expected_incidents: dict[str, ReceiptEntry] = {}
        expected_kv: dict[str, ReceiptEntry] = {}
        for e in entries:
            if e.event_type == INCIDENT_STATE:
                expected_incidents[e.incident_id] = e
            elif e.event_type == KV_STATE:
                expected_kv[e.payload["name"]] = e

        def bad(detail: str, e: ReceiptEntry | None = None) -> ChainVerification:
            return ChainVerification(
                ok=False, entries=base.entries, head_hash=base.head_hash,
                broken_at=e.seq if e else None, detail=detail,
            )

        actual_incidents = {r["incident_id"]: r for r in self.conn.execute("SELECT * FROM incidents").fetchall()}
        for incident_id, e in expected_incidents.items():
            row = actual_incidents.get(incident_id)
            if row is None:
                return bad(f"incident {incident_id} was deleted", e)
            if incident_state_hash(row) != e.payload.get("state_hash"):
                return bad(f"incident {incident_id} does not match its latest signed state", e)
        for incident_id in actual_incidents:
            if incident_id not in expected_incidents:
                return bad(f"incident {incident_id} has no signed state")

        actual_kv = {r["name"]: r for r in self.conn.execute("SELECT * FROM kv").fetchall()}
        for name, e in expected_kv.items():
            row = actual_kv.get(name)
            label = "circuit-breaker state" if name == "breaker" else f"kv entry {name}"
            if row is None:
                return bad(f"{label} was deleted", e)
            if state_hash("kv:" + name, json.loads(row["value"])) != e.payload.get("state_hash"):
                return bad(f"{label} does not match its latest signed state", e)
        for name in actual_kv:
            if name not in expected_kv:
                return bad(f"kv entry {name} has no signed state")
        return base

    def _verify_chain(self) -> ChainVerification:
        prev = GENESIS_HASH
        expected_seq = 1
        count = 0
        last_hash = GENESIS_HASH
        last_seq = 0
        entries = self.receipts()
        for e in entries:
            if e.seq != expected_seq:
                return ChainVerification(ok=False, entries=count, head_hash=prev, broken_at=e.seq, detail="sequence gap: a receipt was deleted")
            if e.prev_hash != prev:
                return ChainVerification(ok=False, entries=count, head_hash=prev, broken_at=e.seq, detail="previous hash mismatch")
            if compute_hash(e.seq, e.ts, e.event_type, e.incident_id, e.payload, e.prev_hash) != e.entry_hash:
                return ChainVerification(ok=False, entries=count, head_hash=prev, broken_at=e.seq, detail="receipt content was altered")
            if not hmac.compare_digest(sign(self.key, e.entry_hash), e.signature):
                return ChainVerification(ok=False, entries=count, head_hash=prev, broken_at=e.seq, detail="signature invalid: receipt forged or signed with another key")
            prev = e.entry_hash
            last_hash, last_seq = e.entry_hash, e.seq
            expected_seq += 1
            count += 1
        head = self.conn.execute("SELECT * FROM chain_head WHERE id = 1").fetchone()
        if head is None:
            if count:
                return ChainVerification(ok=False, entries=count, head_hash=last_hash, detail="signed head record missing")
            return self._verify_state(entries, ChainVerification(ok=True, entries=0, head_hash=GENESIS_HASH, detail="no receipts yet"))
        if not hmac.compare_digest(self._head_sig(head["seq"], head["entry_hash"]), head["signature"]):
            return ChainVerification(ok=False, entries=count, head_hash=last_hash, detail="signed head record forged")
        if head["seq"] != last_seq or head["entry_hash"] != last_hash:
            return ChainVerification(
                ok=False, entries=count, head_hash=last_hash, broken_at=last_seq + 1,
                detail=f"tail deleted: signed head is receipt {head['seq']}, last stored receipt is {last_seq}",
            )
        return self._verify_state(entries, ChainVerification(ok=True, entries=count, head_hash=last_hash, detail="chain intact, all signatures valid"))

    # ----- incidents -----

    def next_incident_id(self) -> str:
        cur = self.conn.cursor()
        cur.execute("BEGIN IMMEDIATE")
        row = cur.execute("SELECT value FROM counters WHERE name = 'incident'").fetchone()
        value = (row["value"] if row else 0) + 1
        cur.execute(
            "INSERT INTO counters (name, value) VALUES ('incident', ?) ON CONFLICT(name) DO UPDATE SET value = excluded.value", (value,)
        )
        cur.execute("COMMIT")
        return f"INC-{value:04d}"

    def save_incident(self, rec: IncidentRecord) -> None:
        with self._transaction():
            self.assert_integrity()
            self.conn.execute(
                "INSERT INTO incidents (incident_id, event_id, service, status, body) VALUES (?,?,?,?,?) "
                "ON CONFLICT(incident_id) DO UPDATE SET status = excluded.status, body = excluded.body",
                (rec.incident_id, rec.event_id, rec.service, rec.status.value, rec.model_dump_json()),
            )
            row = self.conn.execute("SELECT * FROM incidents WHERE incident_id = ?", (rec.incident_id,)).fetchone()
            self.append(
                INCIDENT_STATE,
                rec.incident_id,
                {"status": row["status"], "state_hash": incident_state_hash(row)},
            )

    def get_incident(self, incident_id: str) -> IncidentRecord | None:
        row = self.conn.execute("SELECT body FROM incidents WHERE incident_id = ?", (incident_id,)).fetchone()
        return IncidentRecord.model_validate_json(row["body"]) if row else None

    def get_by_event_id(self, event_id: str) -> IncidentRecord | None:
        row = self.conn.execute("SELECT body FROM incidents WHERE event_id = ?", (event_id,)).fetchone()
        return IncidentRecord.model_validate_json(row["body"]) if row else None

    def list_incidents(self, status: str | None = None, service: str | None = None) -> list[IncidentRecord]:
        sql, clauses, params = "SELECT body FROM incidents", [], []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if service:
            clauses.append("service = ?")
            params.append(service)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY incident_id"
        return [IncidentRecord.model_validate_json(r["body"]) for r in self.conn.execute(sql, params).fetchall()]

    # ----- kv -----

    def get_kv(self, name: str) -> dict | None:
        row = self.conn.execute("SELECT value FROM kv WHERE name = ?", (name,)).fetchone()
        return json.loads(row["value"]) if row else None

    def set_kv(self, name: str, value: dict) -> None:
        with self._transaction():
            self.assert_integrity()
            self.conn.execute(
                "INSERT INTO kv (name, value) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET value = excluded.value",
                (name, canonical(value)),
            )
            payload: dict[str, Any] = {"name": name, "state_hash": state_hash("kv:" + name, value)}
            if name == "breaker":
                payload["states"] = dict(value.get("state", {}))
            self.append(KV_STATE, "_breaker" if name == "breaker" else "_kv:" + name, payload)
