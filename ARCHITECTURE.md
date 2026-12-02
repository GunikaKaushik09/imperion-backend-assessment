# Architecture

## 1. System diagram
```mermaid
flowchart LR
  P[Webhook provider] -->|POST + HMAC| API[FastAPI]
  API -->|1 txn: lookup+verify+INSERT ON CONFLICT| PG[(PostgreSQL + RLS)]
  API -->|enqueue qualify_lead| R[(Redis)]
  R --> W[Celery worker]
  W -->|SET LOCAL tenant| PG
  W -->|validated call| LLM[LLM mock / real API]
  W -->|txn: result + outbox| PG
  W -->|POST X-Delivery-ID| CRM[Tenant CRM / mock]
  B[Celery Beat] -->|every 15 s| W
  W -. reconcile: find_stale_work .-> PG
  U[Tenant client] -->|X-API-Key| API
```
Request-to-delivery: webhook (≈10 ms, no network calls) → `qualify_lead` task → LLM → one DB txn writes `qualification_results` + `outbox_events` + lead status → `dispatch_outbox` task → CRM POST → outcome recorded. Retries are Celery countdown tasks; Beat re-enqueues anything stuck.

## 2. Schema & ownership
`tenants` → `leads` (UNIQUE `(tenant_id, external_lead_id)`, UNIQUE `(tenant_id,id)`) → `qualification_results` (1:1), `outbox_events` (1:1, UNIQUE `delivery_id`) → `delivery_attempts` (UNIQUE `(outbox_id, attempt_no)`), `lead_notes`.
Every tenant-owned table carries `tenant_id`, and children reference `leads(tenant_id,id)` with a **composite FK**, so a child row can never point at another tenant's lead. CHECK constraints enforce status/tier/score/reasoning-length. Migration: `alembic/versions/0001_*.py`.

## 3. Row-Level Security & roles
* Migrations run as the owner (`imperion`, `DATABASE_ADMIN_URL`). The app runs as **`imperion_app`**: `NOSUPERUSER NOBYPASSRLS`, `SELECT/INSERT/UPDATE` only (no DELETE/TRUNCATE; `SELECT` only on `tenants`).
* RLS enabled on all five tenant tables + `tenants`; policy `tenant_id = app_current_tenant()` for USING and WITH CHECK. `app_current_tenant()` = `NULLIF(current_setting('app.current_tenant_id', true), '')::uuid` — unset/cleared context ⇒ NULL ⇒ **no rows** (not an error, not all rows).
* Context is set only by `db.tenant_txn()` with `SET LOCAL` inside `session.begin()`, so it dies at COMMIT/ROLLBACK and cannot leak through the pool.
* Three `SECURITY DEFINER` functions are the only cross-tenant doors, each returning minimal columns: `auth_tenant_by_slug` (webhook secret), `auth_tenant_by_api_key` (hash → id), `find_stale_work` (ids only; no PII). `EXECUTE` revoked from PUBLIC. They rely on the owner bypassing RLS (superuser in compose); RLS is *not* `FORCE`d. If you run migrations as a non-superuser owner you must grant it BYPASSRLS or add FORCE-compatible policies.
* API: every `/v1/leads*` route depends on `current_tenant_id` (API key → tenant) and uses `tenant_txn`; queries also filter `tenant_id` explicitly (defence in depth). Cross-tenant and unknown ids both return an identical 404.
* Workers: tasks carry `tenant_id` explicitly in JSON kwargs; each service call opens its own `tenant_txn`.

## 4. Idempotency & concurrency
`INSERT … ON CONFLICT (tenant_id, external_lead_id) DO NOTHING RETURNING id` — the unique index arbitrates; losers wait for the winner's commit, then read its id. Only the caller whose INSERT returned a row enqueues the job. Duplicates return 200. `external_lead_id` falls back to `X-Idempotency-Key`. Duplicates never overwrite stored data.
If Redis is down after commit, the lead stays `INGESTED` and the sweeper re-enqueues it.

## 5. Transaction boundaries
Webhook: one txn (lookup + HMAC verify + SET LOCAL + insert) then enqueue after commit. Qualify: txn1 read → LLM call (no txn open) → txn2 `SELECT … FOR UPDATE`, status re-check, insert result (ON CONFLICT DO NOTHING) + outbox, status change. Dispatch: txn1 claim → HTTP (no txn) → txn2 record outcome.

## 6. State machine
```
INGESTED ──LLM ok──► [SCORED+DISPATCH_PENDING, one txn] ──2xx/409──► DISPATCHED
   │                         │  ▲ retry (backoff)                         
   │ invalid/exhausted       └──┘ attempts exhausted / permanent 4xx ──► DISPATCH_FAILED ──replay──► DISPATCH_PENDING
   └──► FAILED_PERMANENT
```
**Honest note:** `SCORED` is committed atomically with `DISPATCH_PENDING`, so it is never observable as a resting lead status (the result row proves it). Splitting it into two commits would create a "scored but no durable delivery" window — the exact failure the outbox prevents. The CHECK constraint still permits `SCORED`.

## 7. LLM pipeline, retries, DLQ
| Failure | Handling |
|---|---|
| 429/408/425/5xx, timeout, network | `TransientLLMError` → Celery retry, equal-jitter exponential backoff (base 1 s, cap 30 s), max `LLM_MAX_TRANSIENT_RETRIES=3` retries (4 calls), then `FAILED_PERMANENT/transient_exhausted` |
| Malformed JSON / schema violation (strict Pydantic: int 0–100, HOT/WARM/COLD, reasoning ≤250) | up to **2 self-correction retries** (my reading of "max 2 attempts": 1 initial + 2 = 3 calls), correction hint sent, then `FAILED_PERMANENT/invalid_llm_output` |
| Other 4xx, bad config | immediate `FAILED_PERMANENT/permanent_upstream` |
Poison handling: no DLQ queue; the *dead letter is the row* — `status=FAILED_PERMANENT` with `failure_details` `{category, message, attempts, last_error, last_raw_response(≤500 chars)}`. Operator finds them with `GET /v1/leads?status=FAILED_PERMANENT` and the `lead.failed_permanent` log event. No automatic replay for these (input is bad); fix upstream and re-submit with a new id.
Tasks: JSON serializer only, `acks_late`, `reject_on_worker_lost`, soft 30 s / hard 45 s limits, prefetch 1, Redis visibility timeout 300 s. Task idempotency: status guard + unique constraints. Known limitation: two concurrent deliveries of the same qualify task can each call the LLM once (≤2 calls) but only one result/outbox is ever written.

## 8. Outbox, retries, reconciliation
* Delivery intent = `outbox_events` row committed with the result. `delivery_id = uuid5(tenant, lead)` — identical on every retry/replay, sent as `X-Delivery-ID`, with `X-Correlation-ID`.
* **Claim**: one atomic `UPDATE … SET attempts=attempts+1, locked_until=now()+60s WHERE status='PENDING' AND next_attempt_at<=now() AND (locked_until IS NULL OR locked_until<now()) RETURNING`. Exactly one claimer wins. Completion is compare-and-set on `attempts`, so a worker that lost its lease cannot overwrite a newer attempt (`outbox.lost_lease`).
* Outcomes: 2xx → DISPATCHED (non-JSON body tolerated); **409 → treated as "already delivered"** (CRM dedup) → DISPATCHED; 408/425/429/5xx/network → retry with equal-jitter backoff (base 1 s, cap 60 s) up to `max_attempts=6`, then FAILED; other 4xx → FAILED immediately. Every attempt is stored in `delivery_attempts`.
* **Reconciliation** (`reconcile_stale_work`, Beat every 15 s): `find_stale_work(SLA=30 s)` returns outbox rows `PENDING`, due, lease expired/NULL, `updated_at` older than SLA; and leads `INGESTED` older than SLA. Both are re-enqueued; safe to repeat because claiming is atomic and tasks are idempotent. Stale threshold must exceed the longest legitimate LLM retry chain (~7 s here).
* **Replay**: `POST /v1/leads/{id}/replay` on a FAILED outbox → PENDING with a fresh attempt budget (`max_attempts = attempts + 6`), same delivery id.
* Guarantees: at-least-once delivery attempts, effectively-once CRM record **provided the CRM deduplicates on X-Delivery-ID** (the mock does; real CRMs were not tested).

## 9. `legacy_processor.py` audit
File kept; responsibilities moved: parse→`parse_lead_payload`, persist→`ingest_lead`, payload→`build_crm_payload`, forwarding→`services/outbox.py`; `process_legacy_lead_forward` remains as a compatible shim. The webhook route calls `ingest_lead`.

| # | Location | Defect | Impact | Fix | Evidence |
|---|---|---|---|---|---|
| L1 | `select(Lead).where(Lead.external_lead_id == …)` | no tenant filter | Tenant A's payload with B's external id **found B's lead and overwrote its name/email/message** — cross-tenant write | tenant-scoped insert; RLS | `test_L1_…`, `test_isolation.py` |
| L2 | check-then-insert, no unique constraint | race | concurrent duplicates ⇒ duplicate rows or IntegrityError → 500; duplicate CRM leads | `UNIQUE(tenant_id, external_lead_id)` + `ON CONFLICT DO NOTHING` | `test_L2_…`, `test_webhook.py` burst 30/50 |
| L3 | `else:` branch updates existing lead | replayed/forged events rewrite data | data corruption by anyone who can replay | duplicates are read-only | `test_L3_…` |
| L4 | `str(raw_payload.get(...))` | `None`→`"None"`, numbers coerced, no length limits | junk data; >255 chars → DB error → 500; `ValueError` leaked as 500 | strict Pydantic `LeadPayload`; clean 4xx/ValueError | `test_L4_…` (5 cases), unit tests |
| L5 | `requests.post(..., timeout=5)` inside `async def` | blocking call on the event loop | one slow CRM stalls **all** requests for up to 5 s per call; also CRM call in request path | removed; async `httpx` in worker only; `requests` dropped from requirements | `test_L5_…` (static + <1 s + zero CRM calls) |
| L6 | `lead.notes` after `commit()` | implicit async lazy-load / expired attrs ⇒ `MissingGreenlet` | endpoint crashes after the commit, lead saved but never forwarded | `lazy="raise"` + explicit notes query in qualification | `test_L6_…` |
| L7 | `except Exception: logger.warning` then `forwarded: True` | failure swallowed, success reported falsely | **silent lead loss**, no retry, no record | durable outbox, attempts table, honest `forwarded: False` | `test_L7_…`, `test_delivery.py` |
| L8 | no `X-Delivery-ID` | non-idempotent downstream | retries duplicate CRM leads (the mock even rejects with 400) | deterministic uuid5 header on every attempt | `test_crm_503_storm…`, `test_lost_ack…` |
| L9 | `response.json()` inside the same `try` as `raise_for_status` | a successful 2xx with non-JSON body counted as failure | would trigger a pointless re-send | JSON parse isolated; ignored if absent | code path in `outbox.deliver` — **no dedicated test** |
| L10 | `target_crm_url = tenant.crm_webhook_url or settings.MOCK_CRM_URL`, no validation | SSRF (`file:`, metadata IPs) via tenant-controlled URL | internal network probing | scheme check + optional `CRM_ALLOWED_HOSTS`; default URL kept only as documented dev fallback | `test_crm_url_scheme_validation`, `test_crm_allowlist` (**private-IP/DNS-rebinding blocking not implemented**) |
| L11 | tenant lookup by id on an un-scoped session, correlation id only if supplied, unstructured logs with `external_lead_id`/exception text | no isolation context; untraceable | RLS + `tenant_txn`; generated correlation id; JSON logs without PII | `test_json_logs_…`, `test_correlation_id_…` |

## 10. Security boundaries & assumptions
HMAC secret never logged; unknown tenant and bad signature are indistinguishable (401, dummy compare). Webhook secrets are stored **in plaintext** in `tenants.webhook_secret` (needed for HMAC) — production should encrypt with a KMS/pgcrypto key; not done. API keys are stored as SHA-256 hashes (high-entropy keys assumed). No replay-window/timestamp in the signature (provider contract unknown). No rate limiting. Prompt injection is mitigated only by strict output validation.

## 11. Evidence & test report
Command: `pytest -v` → **99 passed, 0 failed, 0 errors, 0 skipped (99 collected)** in ~119 s.
* Unit (42, in-process; LLM tests use a **synthetic** `httpx.MockTransport`, so they prove adapter logic, not provider behaviour): `tests/unit/`.
* Integration (57): real PostgreSQL, real Redis, real Celery worker + Beat, the starter's mock-services app. Webhook calls enter through `httpx.ASGITransport` (in-process ASGI, not a TCP socket); everything behind it is live.
* **Environment of the recorded run — NOT Docker**: Ubuntu 24.04 sandbox, Python 3.12.3, PostgreSQL 16.15, Redis 7.0.15, services started as host processes. `docker compose` was **not run** here (no Docker available). The compose file, Dockerfile and the `docker compose exec api pytest` path are therefore unverified until you run them once (Python 3.11 image, PG 15).
* "Crash" tests are **simulations** (state seeded directly via owner SQL to represent a killed worker / expired lease); no process was actually SIGKILLed.
* Mock-service additions (stats, triggers, always-503/reject endpoints) are in `mock_services/main.py`; starter behaviour is unchanged. The starter mock LLM fails every 7th call globally; tests align that counter deterministically.
* Edge latency (`scripts/measure_edge_latency.py`, 300 sequential signed unique leads, real uvicorn with pooled DB on a 1-vCPU sandbox, Redis+Postgres local, after 10 warm-up): run 1 p50 9.8 / p95 13.8 / p99 16.0 / max 17.2 ms; run 2 p50 14.3 / p95 21.7 / p99 25.4 / max 29.3 ms. Target <50 ms met locally. Not a load test.
* Not tested: real LLM provider, real CRM, multi-worker-host behaviour, true process-kill recovery, Redis outage at enqueue time (code path exists, untested), the `/health/ready` negative case for a missing worker (only a monkeypatched Redis failure is tested).
