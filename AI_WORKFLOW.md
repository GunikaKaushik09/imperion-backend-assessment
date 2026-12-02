# AI_WORKFLOW.md

> **Disclosure (read first).** This implementation was produced in a single working session with Claude (Anthropic),
> acting on the assessment PDF. The candidate must review, run and be able to explain and modify every file
> (§12.4 of the brief). Items marked **[CANDIDATE TO COMPLETE]** are things only the candidate can truthfully supply.

## 1. Architecture before prompting
The design below was written down before the code was generated in the session (it is the plan the code follows; the
canonical, current version is `ARCHITECTURE.md`). Note: because design and code came from one session, the "before"
here is *ordering within the session*, not a separate earlier day of work.

* **Schema/ownership:** `tenants → leads → {qualification_results, outbox_events → delivery_attempts, lead_notes}`;
  `tenant_id` on every child; composite FKs `(tenant_id, lead_id)`; UNIQUE `(tenant_id, external_lead_id)`.
* **State transitions:** INGESTED → (scored + DISPATCH_PENDING atomically) → DISPATCHED | DISPATCH_FAILED; INGESTED → FAILED_PERMANENT.
* **Idempotency/locking:** DB unique index + `INSERT … ON CONFLICT DO NOTHING RETURNING`; only the winner enqueues.
  Outbox claim = single conditional `UPDATE` taking a time-limited lease; completion is compare-and-set on `attempts`.
* **Transaction boundaries:** never hold a DB transaction across an LLM or CRM HTTP call; re-check state under `FOR UPDATE` before committing results.
* **Tenant context:** `SET LOCAL` in the transaction; app role non-superuser/NOBYPASSRLS; cross-tenant needs only via 3 narrow `SECURITY DEFINER` functions; tenant id passed explicitly in Celery kwargs.
* **Outbox/retry/reconciliation:** deterministic delivery id (uuid5); backoff with jitter; Beat sweep re-enqueues stale PENDING work and stale INGESTED leads.
* **Failure assumptions:** broker can lose/redeliver tasks; workers can die anywhere; CRM can 503 and dedupe on `X-Delivery-ID`; LLM output is untrusted.

## 2. Session transcripts
**[CANDIDATE TO COMPLETE]** Export this conversation as Markdown (or share link) and place it at `docs/transcripts/session-1.md`.
I have deliberately not fabricated a transcript. Strip any secrets before committing.

## 3. Critique / defect-catch log
These are genuine defects that occurred in *this* build (AI-generated code, caught by running it). **[CANDIDATE]** add any
you spot yourself while reviewing — the brief expects you to find and explain them in your own words.

### D1 — Reused named SQL parameter with inconsistent inferred types (`app/services/outbox.py`)
* **AI wrote:** `_FINISH_SQL` used `:status` twice — `SET status = :status` and `CASE WHEN :status = 'DISPATCHED' …`.
* **Why wrong:** asyncpg infers a single type per `$n`; the two uses deduce different types →
  `ProgrammingError: inconsistent types deduced for parameter $1`. The claim had already committed, so the CRM call may have
  happened but the result was never recorded — a real "delivered but not recorded" window (it was only safe because of the lease + 409-dedup design).
* **How found:** first end-to-end smoke test left the lead at `DISPATCH_PENDING, attempts=1`; the worker log showed the exception.
* **Fix:** separate boolean parameter `:is_done`.
* **Proof:** smoke test then reached DISPATCHED after 2×503; `test_crm_503_storm_then_recovery…`, `test_lost_ack_redelivery…`.
  Also exercised the recovery design: the stuck row was picked up by the reconciler.

### D2 — Test fixture that could pass vacuously (RLS negative test)
* **AI wrote:** `two_tenants` fixture created leads but no `lead_notes`; the RLS test asserted "raw session sees 0 rows" for every table.
* **Why wrong:** a table with no data also returns 0 rows — the test would have "proved" RLS on an empty table.
* **How found:** the test also asserted the owner sees >0 rows first; it failed for `lead_notes`.
* **Fix:** fixture inserts a note per tenant. **Proof:** all 6 parametrised table cases pass with non-empty tables.

### D3 — Helper that made a required test impossible (`app/db.py::make_engine`)
* **AI wrote:** `create_async_engine(..., pool_size=10, max_overflow=20, **kw)`.
* **Why wrong:** callers could not override pool size → `TypeError: multiple values for keyword argument`; this blocked the
  pooled-connection tenant-leak test, which needs `pool_size=1` to *force* reuse of one physical connection.
* **How found:** that test errored. **Fix:** merge defaults with overrides in a dict. **Proof:** `test_tenant_context_does_not_leak_through_pooled_connection` (asserts same `pg_backend_pid`, empty GUC, 0 rows).

### D4 — Wrong transaction pattern in a test (autobegin)
* **AI wrote:** executed a query on a session, then `async with s.begin()` on the same session.
* **Why wrong:** SQLAlchemy 2.x autobegins on first execute → "A transaction is already begun". **Fix:** open `begin()` first. Caught by test run.

### Anticipated, not caught by a failing test (honest labelling)
The starter mock LLM returns malformed JSON on every 7th *global* call, which would make "exactly 1 LLM call" assertions flaky.
Identified during test design (not by a failure); handled by aligning the counter in `advance_llm_chaos_slot_*`.

## 4. Review checklist the candidate should walk through before the discussion
`ingest_lead` (race safety) · `db.tenant_txn` / migration RLS policies / NULLIF · `outbox._CLAIM_SQL` and `_FINISH_SQL`
(lease + compare-and-set) · why 409 ⇒ DISPATCHED · `find_stale_work` thresholds · why SCORED isn't resting · what the "crash" tests simulate vs real kills.
