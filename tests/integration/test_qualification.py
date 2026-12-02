"""C - AI qualification pipeline against the REAL mock LLM container + real Celery worker."""
import asyncio

import pytest

from app.config import settings
from app.services import qualification
from tests.integration.conftest import (
    advance_llm_chaos_slot_past, advance_llm_chaos_slot_to_next, api_headers, count, lead_body,
    llm_calls_for, post_lead, wait_for_lead,
)

pytestmark = pytest.mark.integration


async def _run(client, tenant, message, statuses=None, timeout=60):
    r = await post_lead(client, tenant, lead_body(message=message))
    assert r.status_code == 202
    lid = r.json()["lead_id"]
    kw = {"timeout": timeout}
    if statuses:
        kw["statuses"] = statuses
    return lid, await wait_for_lead(client, tenant, lid, **kw)


@pytest.mark.parametrize("trigger,tier,lo,hi", [
    ("Please send pricing", "HOT", 80, 100),  # mock default
    ("TRIGGER_WARM", "WARM", 40, 79),
    ("TRIGGER_COLD", "COLD", 0, 39),
])
async def test_validated_hot_warm_cold_results(client, make_tenant, trigger, tier, lo, hi):
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    lid, final = await _run(client, t, trigger)
    q = final["qualification"]
    assert final["tier"] == q["tier"] == tier and lo <= q["score"] <= hi and len(q["reasoning"]) <= 250
    assert final["status"] == "DISPATCHED" and q["llm_attempts"] == 1
    assert await llm_calls_for(lid) == 1


async def test_schema_violation_is_rejected_after_bounded_corrections_then_failed_permanent(client, make_tenant, admin):
    t = await make_tenant()
    lid, final = await _run(client, t, "TRIGGER_BAD_SCHEMA", statuses={"FAILED_PERMANENT"})
    d = final["failure_details"]
    assert d["category"] == "invalid_llm_output"
    assert d["attempts"] == 1 + settings.LLM_MAX_VALIDATION_RETRIES  # initial + 2 self-correction retries
    assert d["last_error"].startswith("schema_violation") and d["last_raw_response"]
    assert await llm_calls_for(lid) == d["attempts"]  # bounded: never more
    assert final["qualification"] is None and final["delivery"] is None  # nothing downstream for a poisoned lead
    assert await count(admin, "SELECT count(*) FROM outbox_events WHERE tenant_id = :t", t=t.id) == 0


async def test_persistently_malformed_json_goes_failed_permanent_with_diagnostics(client, make_tenant):
    t = await make_tenant()
    lid, final = await _run(client, t, "TRIGGER_MALFORMED_JSON", statuses={"FAILED_PERMANENT"})
    d = final["failure_details"]
    assert d["category"] == "invalid_llm_output" and d["last_error"].startswith("malformed_json")
    assert await llm_calls_for(lid) == 1 + settings.LLM_MAX_VALIDATION_RETRIES
    # operator discoverability: failed items are queryable via the API
    r = await client.get("/v1/leads", params={"status": "FAILED_PERMANENT"}, headers=api_headers(t))
    assert lid in [i["id"] for i in r.json()["items"]]


async def test_malformed_json_is_self_corrected_on_second_call(client, make_tenant):
    await advance_llm_chaos_slot_to_next()  # the next mock call is the "every 7th = malformed" one
    t = await make_tenant()
    lid, final = await _run(client, t, "Normal message")
    assert final["status"] == "DISPATCHED"
    assert final["qualification"]["llm_attempts"] == 2
    assert await llm_calls_for(lid) == 2


async def test_transient_429_is_retried_with_backoff_then_succeeds(client, make_tenant):
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    lid, final = await _run(client, t, "TRIGGER_TRANSIENT_ONCE")
    assert final["status"] == "DISPATCHED"
    assert await llm_calls_for(lid) == 2  # 429 then success


async def test_transient_failures_exhaust_retries_then_failed_permanent(client, make_tenant):
    t = await make_tenant()
    lid, final = await _run(client, t, "TRIGGER_TRANSIENT_ALWAYS", statuses={"FAILED_PERMANENT"}, timeout=90)
    assert final["failure_details"]["category"] == "transient_exhausted"
    assert await llm_calls_for(lid) == 1 + settings.LLM_MAX_TRANSIENT_RETRIES


async def test_qualification_task_is_idempotent_when_delivered_twice(client, make_tenant, admin):
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    r = await post_lead(client, t, lead_body(message="TRIGGER_WARM"))
    lid = r.json()["lead_id"]
    await wait_for_lead(client, t, lid)
    import uuid
    again = await qualification.run(t.id, uuid.UUID(lid))  # simulated redelivery
    assert again.status == "skipped" and await llm_calls_for(lid) == 1


async def test_concurrent_duplicate_tasks_produce_one_result_and_one_outbox(client, make_tenant, admin):
    """Two workers racing on the same lead (broker redelivery): DB constraints + FOR UPDATE keep one result."""
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    from app.security import sign  # noqa: F401  (ingest through DB directly: no Celery enqueue)
    import json, uuid
    from sqlalchemy import text
    lead_id = uuid.uuid4()
    async with admin.begin() as c:
        await c.execute(text("INSERT INTO leads (id, tenant_id, external_lead_id, name, email, raw_payload, status) "
                             "VALUES (:i, :t, :e, 'n', 'e@e.ee', '{}', 'INGESTED')"),
                        {"i": lead_id, "t": t.id, "e": uuid.uuid4().hex})
    results = await asyncio.gather(qualification.run(t.id, lead_id), qualification.run(t.id, lead_id))
    assert sorted(r.status for r in results).count("scored") >= 1
    assert await count(admin, "SELECT count(*) FROM qualification_results WHERE lead_id = :l", l=lead_id) == 1
    assert await count(admin, "SELECT count(*) FROM outbox_events WHERE lead_id = :l", l=lead_id) == 1
