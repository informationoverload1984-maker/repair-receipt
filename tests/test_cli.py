import json

from repair_receipt.cli import main


def test_demo(tmp_path, examples_dir, capsys):
    rc = main(["demo", "--examples", str(examples_dir), "--db", str(tmp_path / "demo.sqlite")])
    out = capsys.readouterr().out
    assert rc == 0
    assert "DEMO PASSED" in out
    assert "checkout-api: timeout -> HEALED" in out
    assert "AWAITING_ROLLBACK_APPROVAL" in out and "ROLLED_BACK" in out
    assert "CIRCUIT_OPEN" in out
    assert "duplicate delivery ignored" in out
    assert "verify: OK" in out


def test_ingest_decide_verify(tmp_path, examples_dir, capsys):
    db = str(tmp_path / "c.sqlite")
    assert main(["ingest", str(examples_dir), "--db", db, "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    waiting = [d["incident"]["incident_id"] for d in data if d["incident"]["status"] == "AWAITING_ROLLBACK_APPROVAL"]
    assert len(waiting) == 1
    assert main(["decide", waiting[0], "reject", "--operator", "op-1", "--db", db]) == 0
    assert "ROLLBACK_REJECTED" in capsys.readouterr().out
    assert main(["decide", waiting[0], "approve", "--operator", "op-1", "--db", db]) == 3
    capsys.readouterr()
    assert main(["verify-receipts", "--db", db]) == 0
    assert "receipt chain: OK" in capsys.readouterr().out


def test_verify_fails_after_tamper(tmp_path, examples_dir, capsys):
    import sqlite3

    db = str(tmp_path / "t.sqlite")
    main(["demo", "--examples", str(examples_dir), "--db", db])
    capsys.readouterr()
    conn = sqlite3.connect(db)
    conn.execute("DROP TRIGGER receipts_no_delete")
    conn.execute("DELETE FROM receipts WHERE seq = 3")
    conn.commit()
    conn.close()
    assert main(["verify-receipts", "--db", db, "--json"]) == 1
    assert json.loads(capsys.readouterr().out)["ok"] is False


def test_ingest_bad_file(tmp_path, capsys):
    bad = tmp_path / "bad.json"
    bad.write_text('{"nope": 1}')
    assert main(["ingest", str(bad), "--db", str(tmp_path / "b.sqlite")]) == 2
