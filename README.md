# Repair Receipt

Staging incident recovery with a signed receipt for every step. It takes incident webhooks from n8n or Linear, retries only when retrying is safe, stops retrying a service that keeps flapping, checks the result with fixed rules, and asks a person before any rollback. Every action is written to a SQLite receipt log that is hash-chained and HMAC signed.

All example data is synthetic. The app runs offline with no API key and no GPU.

## What it does

- Reads n8n webhook items, Linear issue webhooks and flat incident JSON into one typed incident.
- Ignores a redelivered webhook with the same `event_id`, so a duplicate delivery never triggers a second retry.
- Retries automatically only when the error is transient (timeout, 502, 503, 504, 429, connection reset) and the operation is marked idempotent. At most 2 retries, and every attempt reuses one stable idempotency key for the logical operation (`<event_id>:retry`), with the attempt number recorded separately. If an attempt is applied but the acknowledgement is lost to a timeout, the retry is a replay on the server and the operation is not applied twice.
- Never retries destructive or schema-migration errors automatically. Those go to rollback approval, or to escalation if there is no previous release.
- Keeps a sliding-window circuit breaker per service. Three failures within 300 seconds open it (the window is inclusive, so failures spanning exactly 300 seconds open it and 301 seconds do not); automated retries stop and the incident waits for human review. After a 600 second cooldown the breaker is half-open and allows one probe.
- Runs a deterministic post-action eval gate after a successful retry: health status 200, p99 latency at most 500 ms, error rate at most 0.02, schema contract holds, and no failed regression assertions.
- Marks an incident `HEALED` only when the eval gate passes. If the gate fails, it proposes a rollback to the previous release and waits in `AWAITING_ROLLBACK_APPROVAL`.
- Records a human rollback decision with operator ID and rationale. A second decision, or a rollback of a healed or circuit-open incident, is refused with HTTP 409. If the service has moved to a newer release since the proposal, or the post-rollback health check fails, the rollback is marked `ROLLBACK_FAILED`.
- Optionally asks the Grok API, then a local open-weight model (Qwen on llama.cpp or vLLM), for a short summary and runbook rationale. The model only writes text. It cannot change retries, breaker state, eval verdicts or decisions. With no model configured, a deterministic offline note is used.
- Signs every receipt with HMAC-SHA256 and links it to the one before with SHA-256. `verify_chain()` detects altered, forged and deleted receipts, including a deleted tail.

## Architecture

```mermaid
flowchart LR
    A["n8n or Linear incident webhook"] --> B["FastAPI POST /webhooks/incident"]
    B --> C["Normalise and deduplicate by event_id"]
    C --> D["Circuit breaker per service"]
    D -->|OPEN| H["CIRCUIT_OPEN: human review"]
    D -->|CLOSED| E["Bounded safe auto-retry, max 2"]
    E --> F["Deterministic post-action eval gate"]
    F -->|pass| G["HEALED"]
    F -->|fail| I["AWAITING_ROLLBACK_APPROVAL"]
    E -->|retries exhausted or unsafe| I
    I --> J["Human rollback decision: approve or reject"]
    J -->|approve| K["ROLLED_BACK"]
    J -->|reject| L["ROLLBACK_REJECTED"]
    T["Triage adapter: Grok API, local Qwen, offline fallback"] -.->|summary text only| C
    C --> R["SQLite receipt log: SHA-256 chain and HMAC-SHA256 signatures"]
    E --> R
    F --> R
    J --> R
    H --> R
```

## Layout

```text
repair-receipt/
  pyproject.toml
  README.md
  examples/
    01_transient_timeout.json
    02_bad_deploy_eval_fail.json
    03_flapping_circuit_breaker.json
  src/repair_receipt/
    models.py          typed incidents, retries, breakers, evals, decisions, receipts
    webhooks.py        n8n, Linear and generic payload parsing
    state_machine.py   bounded safe retry policy and sliding-window circuit breaker
    eval_gate.py       deterministic post-action checks
    receipts.py        SQLite store and signed, hash-chained receipt log
    triage_adapter.py  Grok API and local open-weight adapter with offline fallback
    service.py         orchestration and human rollback decisions
    api.py             FastAPI application
    cli.py             command line interface
  tests/
```

## Setup

```bash
git clone https://github.com/informationoverload1984-maker/repair-receipt.git
cd repair-receipt
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
```

## 60-second demo

```bash
.venv/bin/repair-receipt demo
```

What the demo shows:

1. `01_transient_timeout.json` (n8n shape): `checkout-api` times out, retry 1 fails, retry 2 succeeds, all five eval checks pass, status `HEALED`.
2. `02_bad_deploy_eval_fail.json` (Linear shape): `billing-worker` answers after a retry, but p99 latency is 1840 ms, the error rate is 0.17 and a regression assertion failed. The eval gate fails and a rollback to `billing-worker@4.2.6` waits for a person. The demo then records an approval by `oncall-demo`, and the status becomes `ROLLED_BACK`.
3. `03_flapping_circuit_breaker.json`: three `inventory-sync` failures inside four minutes. The third opens the breaker, and no retry runs.
4. The first webhook is delivered again and marked as a duplicate.
5. Guard checks: a second decision on the rollback and a rollback of a healed incident are both refused.
6. The receipt log is printed and verified.

Other commands:

```bash
.venv/bin/repair-receipt ingest examples/
.venv/bin/repair-receipt decide INC-0002 approve --operator op-7 --rationale "checked metrics"
.venv/bin/repair-receipt verify-receipts --db demo_repair_receipt.sqlite
.venv/bin/repair-receipt serve --port 8766
```

## HTTP API

```bash
curl -s localhost:8766/health
curl -s -X POST localhost:8766/webhooks/incident -H 'Content-Type: application/json' -d @examples/02_bad_deploy_eval_fail.json
curl -s localhost:8766/incidents
curl -s localhost:8766/incidents/INC-0001
curl -s -X POST localhost:8766/incidents/INC-0001/rollback-decision -H 'Content-Type: application/json' \
  -d '{"decision": "approve", "operator_id": "op-7", "rationale": "Checked metrics"}'
curl -s localhost:8766/circuit-breakers
curl -s localhost:8766/receipts
curl -s localhost:8766/receipts/verify
```

| Method and path | Purpose |
| --- | --- |
| `GET /health` | Liveness and which triage path is configured |
| `POST /webhooks/incident` | Ingest an n8n, Linear or generic incident; 422 if unreadable |
| `GET /incidents`, `GET /incidents/{id}` | List (filter by `status` or `service`) or fetch one incident |
| `POST /incidents/{id}/rollback-decision` | Human approve or reject; 409 if already decided, healed or not awaiting approval; 404 if unknown |
| `GET /circuit-breakers` | Per-service breaker state and failures in the window |
| `GET /receipts` | Signed receipt log, optionally filtered by `incident_id` |
| `GET /receipts/verify` | Signature and hash-chain verification |

## Models (optional)

By default no model is called. To use the Grok API, set `REPAIR_RECEIPT_GROK_API_KEY`. To use a local llama.cpp or vLLM server, set `REPAIR_RECEIPT_LOCAL_URL`, for example `http://127.0.0.1:8080`. If Grok fails, the local model is tried; if that fails too, the offline note is used.

## Receipt chain

Each receipt stores `prev_hash`, `entry_hash` and `signature`. `entry_hash` is the SHA-256 of the canonical JSON of the sequence number, timestamp, event type, incident ID, payload and previous hash. `signature` is HMAC-SHA256 of `entry_hash` with the key from `REPAIR_RECEIPT_HMAC_KEY` (a fixed local demo key if unset). A signed head record stores the latest sequence and hash. SQLite triggers refuse `UPDATE` and `DELETE` on the receipt table.

Every write to an incident and every write to the circuit-breaker state also appends a signed receipt in the same SQLite transaction. That receipt holds a SHA-256 hash of the canonical saved state. Verification compares the `incidents` and `kv` tables with the latest signed state for each row, so an edited, inserted or deleted row is reported. The API and CLI run this check before ingesting an incident or recording a rollback decision, and refuse the action if it fails (HTTP 409 from the API). Databases created before this check was added have no signed state and fail verification; start with a new database or rerun the demo.

## Tests

```bash
.venv/bin/python -m pytest -v
```

## Limits

- This is a minimum viable build. Retry outcomes and post-action metrics come from the synthetic payloads; it does not call a real staging service, n8n or Linear.
- There is no webhook signature check on incoming alerts, no n8n workflow export and no Linear issue creation yet.
- Retry and breaker thresholds are fixed in `state_machine.py`; eval budgets are fixed in `eval_gate.py`.
- Breaker state is judged at the latest event time recorded for each service, so replaying old timestamps behaves the same as live traffic.
- The HMAC key sits on the same machine as the database. The chain shows tampering by someone without the key; it does not stop someone who holds both the key and the file. Keep the key and database on controlled storage.
- The API has no authentication and is meant for local use.
