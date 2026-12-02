"""D - Dual-write durability: outbox, retries, deterministic delivery id, crash recovery, replay,
reconciliation. Real Postgres + real Celery worker + real mock CRM container (random-ish 503 / dedupe)."""
import asyncio
import uuid

import pytest
from sqlalchemy import text

from app import tasks
from app.db import system_txn
from app.services import outbox
from app.services.outbox import delivery_id_for
from tests.integration.conftest import (
    MOCK_BASE, advance_llm_chaos_slot_past, api_headers, attempts_rows, lead_body, mock_get, outbox_row,
    post_lead, seed_outbox, wait_for, wait_for_lead,
)

pytestmark = pytest.mark.integration


async def _wait_outbox(admin, oid, statuses=("DISPATCHED", "FAILED"), timeout=60):
    async def check():
        row = await outbox_row(admin, oid)
        return row if row["status"] in statuses else None
    return await wait_for(check, timeout)


async def test_crm_503_storm_then_recovery_reuses_one_deterministic_delivery_id(client, make_tenant, admin):
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    r = await post_lead(client, t, lead_body(), headers={"X-Correlation-ID": "corr-e2e-001"})
    lid = r.json()["lead_id"]
    final = await wait_for_lead(client, t, lid)
    assert final["status"] == "DISPATCHED"
    d = final["delivery"]
    assert d["delivery_id"] == str(delivery_id_for(t.id, uuid.UUID(lid)))  # deterministic
    ob = await _wait_outbox(admin, uuid.UUID((await _outbox_id(admin, lid))))
    rows = await attempts_rows(admin, ob["id"])
    assert [(x["status_code"], x["outcome"]) for x in rows] == [(503, "retry_scheduled"), (503, "retry_scheduled"), (200, "dispatched")]
    crm = await mock_get(f"/mock-crm/deliveries/{d['delivery_id']}")
    assert crm["attempts"] == 3 and crm["created"] == 1  # same id on every retry, one record
    assert crm["correlation_id"] == "corr-e2e-001"  # correlation id propagated into the CRM request


async def _outbox_id(admin, lead_id):
    async with admin.connect() as c:
        return str((await c.execute(text("SELECT id FROM outbox_events WHERE lead_id = :l"), {"l": lead_id})).scalar_one())


async def test_permanent_4xx_is_not_retried(make_tenant, admin):
    t = await make_tenant(crm_url=f"{MOCK_BASE}/mock-crm/reject")
    lead_id, oid, _ = await seed_outbox(admin, t)
    out = await outbox.deliver(t.id, oid)
    assert out.result == "failed"
    row = await outbox_row(admin, oid)
    assert row["status"] == "FAILED" and row["attempts"] == 1 and row["last_error"] == "HTTP 422"
    async with admin.connect() as c:
        assert (await c.execute(text("SELECT status FROM leads WHERE id = :l"), {"l": lead_id})).scalar_one() == "DISPATCH_FAILED"


async def test_503_outage_exhausts_bounded_retries_then_replay_after_recovery(client, make_tenant, admin):
    t = await make_tenant(crm_url=f"{MOCK_BASE}/mock-crm/always-503")
    lead_id, oid, delivery_id = await seed_outbox(admin, t, max_attempts=3)
    tasks.enqueue_dispatch(t.id, oid, "corr-outage")
    ob = await _wait_outbox(admin, oid, statuses=("FAILED",), timeout=60)
    assert ob["attempts"] == 3 and "attempts exhausted" in ob["last_error"]
    assert (await client.get(f"/v1/leads/{lead_id}", headers=api_headers(t))).json()["status"] == "DISPATCH_FAILED"

    # CRM comes back: operator/tenant replays through the API
    async with admin.begin() as c:
        await c.execute(text("UPDATE tenants SET crm_webhook_url = :u WHERE id = :i"), {"u": f"{MOCK_BASE}/mock-crm/leads", "i": t.id})
    r = await client.post(f"/v1/leads/{lead_id}/replay", headers=api_headers(t))
    assert r.status_code == 202 and r.json()["delivery_id"] == str(delivery_id)  # same delivery id
    ob = await _wait_outbox(admin, oid, statuses=("DISPATCHED",), timeout=60)
    assert ob["status"] == "DISPATCHED" and ob["attempts"] > 3
    assert (await client.get(f"/v1/leads/{lead_id}", headers=api_headers(t))).json()["status"] == "DISPATCHED"


async def test_replay_of_a_healthy_delivery_is_409(client, make_tenant, admin):
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    lid = (await post_lead(client, t, lead_body())).json()["lead_id"]
    await wait_for_lead(client, t, lid)
    assert (await client.post(f"/v1/leads/{lid}/replay", headers=api_headers(t))).status_code == 409


async def test_ten_workers_racing_for_one_outbox_row_make_exactly_one_crm_call(make_tenant, admin):
    t = await make_tenant()
    _, oid, delivery_id = await seed_outbox(admin, t)
    outcomes = await asyncio.gather(*[outbox.deliver(t.id, oid) for _ in range(10)])
    assert sorted(o.result for o in outcomes).count("not_claimable") == 9
    assert (await mock_get(f"/mock-crm/deliveries/{delivery_id}"))["attempts"] == 1  # lease prevented 9 duplicate calls


async def test_crash_after_db_commit_before_delivery_is_recovered_by_reconciliation(make_tenant, admin):
    """Worker died after committing the outbox row, before any dispatch was enqueued."""
    t = await make_tenant()
    lead_id, oid, delivery_id = await seed_outbox(admin, t, stale=True)
    async with system_txn() as s:  # the sweeper's own query sees it
        rows = (await s.execute(text("SELECT entity_id FROM find_stale_work(30, 100)"))).scalars().all()
    assert oid in rows
    await tasks._reconcile()
    ob = await _wait_outbox(admin, oid, statuses=("DISPATCHED",))
    assert ob["status"] == "DISPATCHED"
    crm = await mock_get(f"/mock-crm/deliveries/{delivery_id}")
    assert crm["created"] == 1


async def test_crash_mid_delivery_expired_lease_is_recovered_but_active_lease_is_respected(make_tenant, admin):
    t = await make_tenant()
    # (a) worker killed while delivering: attempt 1 was claimed, lease expired, nothing recorded
    _, expired_oid, expired_delivery = await seed_outbox(admin, t, attempts=1, lease="expired")
    # (b) another worker legitimately holds an unexpired lease
    _, active_oid, active_delivery = await seed_outbox(admin, t, attempts=1, lease="active")
    async with system_txn() as s:
        stale = set((await s.execute(text("SELECT entity_id FROM find_stale_work(30, 100)"))).scalars().all())
    assert expired_oid in stale and active_oid not in stale
    assert (await outbox.deliver(t.id, active_oid)).result == "not_claimable"
    assert (await mock_get(f"/mock-crm/deliveries/{active_delivery}"))["attempts"] == 0
    await tasks._reconcile()
    ob = await _wait_outbox(admin, expired_oid, statuses=("DISPATCHED",))
    assert ob["attempts"] >= 2  # continued numbering after the lost attempt
    assert (await mock_get(f"/mock-crm/deliveries/{expired_delivery}"))["created"] == 1


async def test_reconciliation_is_safe_to_run_repeatedly(make_tenant, admin):
    t = await make_tenant()
    _, oid, delivery_id = await seed_outbox(admin, t)
    await asyncio.gather(tasks._reconcile(), tasks._reconcile(), tasks._reconcile())
    ob = await _wait_outbox(admin, oid, statuses=("DISPATCHED",))
    crm = await mock_get(f"/mock-crm/deliveries/{delivery_id}")
    assert crm["created"] == 1
    assert crm["attempts"] == ob["attempts"] == 3  # 2 CRM 503s + 1 success; no extra calls from repeated sweeps
    assert len(await attempts_rows(admin, oid)) == 3


async def test_lost_ack_redelivery_gets_409_from_crm_and_is_marked_dispatched_without_duplicate_record(client, make_tenant, admin):
    """CRM accepted the lead but we crashed before recording success; redelivery with the same
    X-Delivery-ID must be treated as 'already delivered' and must NOT create a second record."""
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    lid = (await post_lead(client, t, lead_body())).json()["lead_id"]
    final = await wait_for_lead(client, t, lid)
    delivery_id = final["delivery"]["delivery_id"]
    oid = uuid.UUID(await _outbox_id(admin, lid))
    async with admin.begin() as c:  # forget that it was delivered
        await c.execute(text("UPDATE outbox_events SET status='PENDING', next_attempt_at=now(), locked_until=NULL WHERE id=:o"), {"o": oid})
        await c.execute(text("UPDATE leads SET status='DISPATCH_PENDING' WHERE id=:l"), {"l": lid})
    tasks.enqueue_dispatch(t.id, oid, None)
    ob = await _wait_outbox(admin, oid, statuses=("DISPATCHED",))
    rows = await attempts_rows(admin, oid)
    assert rows[-1]["status_code"] == 409 and rows[-1]["outcome"] == "duplicate_ack"
    crm = await mock_get(f"/mock-crm/deliveries/{delivery_id}")
    assert crm["created"] == 1 and crm["attempts"] == 4  # the 4th call was the deduplicated one
    assert ob["status"] == "DISPATCHED"
