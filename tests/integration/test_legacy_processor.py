"""E - legacy_processor.py audit: each test pins one defect from ARCHITECTURE.md §9 (live Postgres)."""
import asyncio
import inspect
import pathlib
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import InvalidRequestError

from app.db import tenant_txn
from app.models import Lead
from app.services import legacy_processor, qualification
from app.services.legacy_processor import process_legacy_lead_forward
from tests.integration.conftest import advance_llm_chaos_slot_past, count, mock_get, outbox_row

pytestmark = pytest.mark.integration
ROOT = pathlib.Path(__file__).resolve().parents[2]


async def _shim(tenant_id, payload):
    async with tenant_txn(tenant_id) as s:
        return await process_legacy_lead_forward(s, tenant_id, payload, "corr-legacy")


async def test_L1_lookup_is_tenant_scoped_a_foreign_external_id_cannot_overwrite_another_tenants_lead(make_tenant, admin):
    a, b = await make_tenant(), await make_tenant()
    rb = await _shim(b.id, {"external_lead_id": "SHARED", "name": "Bob Owner", "email": "bob@b.test"})
    ra = await _shim(a.id, {"external_lead_id": "SHARED", "name": "Mallory", "email": "m@a.test"})
    assert ra["lead_id"] != rb["lead_id"] and ra["created"] and rb["created"]
    async with admin.connect() as c:
        name = (await c.execute(text("SELECT name FROM leads WHERE id = :i"), {"i": rb["lead_id"]})).scalar_one()
    assert name == "Bob Owner"  # the original code's unfiltered SELECT would have rewritten this row


async def test_L2_concurrent_duplicates_create_one_row_and_exactly_one_creator(make_tenant, admin):
    t = await make_tenant()
    payload = {"external_lead_id": "RACE", "name": "n", "email": "e@e.ee"}
    results = await asyncio.gather(*[_shim(t.id, payload) for _ in range(20)])
    assert sum(r["created"] for r in results) == 1 and len({r["lead_id"] for r in results}) == 1
    assert await count(admin, "SELECT count(*) FROM leads WHERE tenant_id = :t", t=t.id) == 1


async def test_L3_replayed_event_never_rewrites_stored_data(make_tenant, admin):
    t = await make_tenant()
    await _shim(t.id, {"external_lead_id": "K", "name": "Original", "email": "o@o.oo", "message": "first"})
    again = await _shim(t.id, {"external_lead_id": "K", "name": "Changed", "email": "x@x.xx", "message": "second"})
    assert again["created"] is False
    async with admin.connect() as c:
        row = (await c.execute(text("SELECT name, email, message FROM leads WHERE tenant_id = :t"), {"t": t.id})).one()
    assert tuple(row) == ("Original", "o@o.oo", "first")


@pytest.mark.parametrize("bad", [
    {"name": "n", "email": "e@e.ee"},                                        # no external id
    {"external_lead_id": "x", "name": "n"},                                  # no email
    {"external_lead_id": "x", "name": None, "email": "e@e.ee"},              # str(None) == "None" in the original
    {"external_lead_id": "x", "name": "n", "email": "e@e.ee", "message": 5}, # non-string coerced silently
    {"external_lead_id": "x" * 300, "name": "n", "email": "e@e.ee"},         # would overflow VARCHAR(255) -> DB 500
])
async def test_L4_invalid_input_is_a_clean_ValueError_not_a_db_error_or_stringified_none(make_tenant, bad):
    t = await make_tenant()
    with pytest.raises(ValueError):
        await _shim(t.id, bad)


async def test_L5_no_blocking_http_in_async_path_and_no_inline_crm_call(make_tenant):
    src = inspect.getsource(legacy_processor)
    assert "import requests" not in src and "requests.post" not in src
    assert "requests" not in (ROOT / "requirements.txt").read_text().lower().split()
    t = await make_tenant()
    before = (await mock_get("/mock-crm/stats"))["total_attempts"]
    started = asyncio.get_running_loop().time()
    out = await _shim(t.id, {"external_lead_id": "NOCALL", "name": "n", "email": "e@e.ee"})
    assert asyncio.get_running_loop().time() - started < 1.0
    assert out["forwarded"] is False and out["queued"] is True  # honest result (original always said forwarded=True)
    assert (await mock_get("/mock-crm/stats"))["total_attempts"] == before


async def test_L6_notes_are_loaded_by_explicit_query_and_implicit_lazy_load_fails_loudly(make_tenant, admin):
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    out = await _shim(t.id, {"external_lead_id": "NOTES", "name": "n", "email": "e@e.ee", "message": "hi"})
    lead_id = uuid.UUID(out["lead_id"])
    async with admin.begin() as c:
        for txt in ("first note", "second note"):
            await c.execute(text("INSERT INTO lead_notes (tenant_id, lead_id, content) VALUES (:t, :l, :c)"), {"t": t.id, "l": lead_id, "c": txt})
    # (a) the original did `lead.notes` after commit => implicit lazy load in async => MissingGreenlet
    async with tenant_txn(t.id) as s:
        lead = await s.get(Lead, lead_id)
        with pytest.raises(InvalidRequestError):
            _ = lead.notes
    # (b) the refactor loads notes explicitly and ships them in the durable outbox payload
    res = await qualification.run(t.id, lead_id)
    assert res.status == "scored"
    row = await outbox_row(admin, res.outbox_id)
    assert row["payload"]["notes"] == ["first note", "second note"]


async def test_L7_crm_delivery_is_durable_and_reported_not_swallowed(make_tenant, admin):
    """Original: CRM failure was logged and swallowed; the lead was reported as forwarded and never retried."""
    await advance_llm_chaos_slot_past()
    t = await make_tenant()
    out = await _shim(t.id, {"external_lead_id": "DUR", "name": "n", "email": "e@e.ee"})
    res = await qualification.run(t.id, uuid.UUID(out["lead_id"]))
    row = await outbox_row(admin, res.outbox_id)
    assert row["status"] == "PENDING" and row["delivery_id"] is not None and row["max_attempts"] > 1
