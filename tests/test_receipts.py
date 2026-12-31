import sqlite3

import pytest

from repair_receipt.receipts import Store


def fill(store, n=4):
    for i in range(n):
        store.append("evt", f"INC-{i:04d}", {"i": i})


def tamper(store, sql, params=()):
    store.conn.execute("DROP TRIGGER IF EXISTS receipts_no_update")
    store.conn.execute("DROP TRIGGER IF EXISTS receipts_no_delete")
    store.conn.execute(sql, params)


def test_chain_links_and_verifies(store):
    fill(store)
    rs = store.receipts()
    assert rs[0].prev_hash == "0" * 64
    for a, b in zip(rs, rs[1:]):
        assert b.prev_hash == a.entry_hash
    v = store.verify_chain()
    assert v.ok and v.entries == 4


def test_empty_log_ok(store):
    assert store.verify_chain().ok


def test_triggers_block_update_and_delete(store):
    fill(store, 1)
    with pytest.raises(sqlite3.DatabaseError):
        store.conn.execute("UPDATE receipts SET event_type = 'x'")
    with pytest.raises(sqlite3.DatabaseError):
        store.conn.execute("DELETE FROM receipts")
    assert store.verify_chain().ok


def test_altered_payload_detected(store):
    fill(store)
    tamper(store, "UPDATE receipts SET payload = ? WHERE seq = 2", ('{"i":99}',))
    v = store.verify_chain()
    assert not v.ok and v.broken_at == 2 and "altered" in v.detail


def test_forged_signature_detected(store):
    fill(store)
    tamper(store, "UPDATE receipts SET signature = ? WHERE seq = 3", ("ab" * 32,))
    v = store.verify_chain()
    assert not v.ok and v.broken_at == 3 and "signature" in v.detail


def test_rehashed_forgery_without_key_detected(store):
    from repair_receipt.receipts import compute_hash

    fill(store)
    r = store.receipts()[1]
    new_hash = compute_hash(r.seq, r.ts, "forged", r.incident_id, r.payload, r.prev_hash)
    tamper(store, "UPDATE receipts SET event_type = 'forged', entry_hash = ? WHERE seq = 2", (new_hash,))
    v = store.verify_chain()
    assert not v.ok and "signature" in v.detail


def test_wrong_key_detected(store, tmp_path):
    fill(store)
    other = Store(store.path, key="other-key")
    v = other.verify_chain()
    other.close()
    assert not v.ok and "signature" in v.detail


def test_middle_deletion_detected(store):
    fill(store)
    tamper(store, "DELETE FROM receipts WHERE seq = 2")
    v = store.verify_chain()
    assert not v.ok and "gap" in v.detail


def test_tail_deletion_detected(store):
    fill(store)
    tamper(store, "DELETE FROM receipts WHERE seq = 4")
    v = store.verify_chain()
    assert not v.ok and "tail deleted" in v.detail


def test_head_forgery_detected(store):
    fill(store)
    store.conn.execute("UPDATE chain_head SET signature = 'ff'")
    v = store.verify_chain()
    assert not v.ok and "head" in v.detail


def test_filter_by_incident(store):
    fill(store)
    assert len(store.receipts("INC-0002")) == 1
