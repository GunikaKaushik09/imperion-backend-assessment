"""B - Multi-tenant isolation: API scoping + PostgreSQL RLS (live Postgres, app role)."""
import uuid

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app import db
from app.config import settings
from app.db import SessionLocal, make_engine, tenant_txn
from app.services import outbox, qualification
from tests.integration.conftest import (
    api_headers, count, lead_body, outbox_row, post_lead, seed_outbox, wait_for_lead,
)

pytestmark = pytest.mark.integration
TENANT_TABLES = ["leads", "qualification_results", "outbox_events", "delivery_attempts", "lead_notes", "tenants"]


@pytest.fixture
async def two_tenants(client, make_tenant, admin):
    a, b = await make_tenant(), await make_tenant()
    ra, rb = await post_lead(client, a, lead_body("A-1")), await post_lead(client, b, lead_body("B-1"))
    await wait_for_lead(client, a, ra.json()["lead_id"])
    await wait_for_lead(client, b, rb.json()["lead_id"])
    async with admin.begin() as c:  # one note per tenant so every RLS table has data to hide
        for tenant, lid in ((a, ra), (b, rb)):
            await c.execute(text("INSERT INTO lead_notes (tenant_id, lead_id, content) VALUES (:t, :l, 'note')"),
                            {"t": tenant.id, "l": lid.json()["lead_id"]})
    return a, b, ra.json()["lead_id"], rb.json()["lead_id"]


async def test_tenant_a_cannot_list_tenant_b_leads(client, two_tenants):
    a, b, lead_a, lead_b = two_tenants
    ids = [i["id"] for i in (await client.get("/v1/leads", headers=api_headers(a))).json()["items"]]
    assert lead_a in ids and lead_b not in ids


async def test_cross_tenant_fetch_and_replay_are_404_and_indistinguishable_from_missing(client, two_tenants):
    a, b, lead_a, lead_b = two_tenants
    missing = str(uuid.uuid4())
    r_other = await client.get(f"/v1/leads/{lead_b}", headers=api_headers(a))
    r_missing = await client.get(f"/v1/leads/{missing}", headers=api_headers(a))
    assert r_other.status_code == r_missing.status_code == 404
    assert r_other.json() == r_missing.json()  # no existence oracle
    p_other = await client.post(f"/v1/leads/{lead_b}/replay", headers=api_headers(a))
    p_missing = await client.post(f"/v1/leads/{missing}/replay", headers=api_headers(a))
    assert p_other.status_code == p_missing.status_code == 404 and p_other.json() == p_missing.json()
    assert (await client.get(f"/v1/leads/{lead_a}", headers=api_headers(a))).status_code == 200


async def test_api_requires_valid_key(client, make_tenant):
    t = await make_tenant()
    assert (await client.get("/v1/leads")).status_code == 401
    assert (await client.get("/v1/leads", headers={"X-API-Key": "nope"})).status_code == 401
    assert (await client.get("/v1/leads", headers=api_headers(t))).status_code == 200


@pytest.mark.parametrize("table", TENANT_TABLES)
async def test_rls_raw_session_without_tenant_context_sees_nothing(two_tenants, admin, table):
    assert await count(admin, f"SELECT count(*) FROM {table}") > 0  # data exists (owner view)
    async with SessionLocal() as s:  # runtime role, NO SET LOCAL
        assert (await s.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one() == 0


async def test_rls_blocks_writes_without_or_with_wrong_tenant_context(two_tenants):
    a, b, lead_a, lead_b = two_tenants
    async with SessionLocal() as s:
        with pytest.raises(DBAPIError):
            async with s.begin():
                await s.execute(text(
                    "INSERT INTO leads (tenant_id, external_lead_id, name, email, raw_payload) "
                    "VALUES (:t, 'x', 'n', 'e@e.ee', '{}')"), {"t": a.id})
    async with SessionLocal() as s:  # context = A, try to write a row owned by B
        with pytest.raises(DBAPIError):
            async with s.begin():
                await db.set_tenant(s, a.id)
                await s.execute(text(
                    "INSERT INTO leads (tenant_id, external_lead_id, name, email, raw_payload) "
                    "VALUES (:t, 'x', 'n', 'e@e.ee', '{}')"), {"t": b.id})
    async with tenant_txn(a.id) as s:  # context = A cannot UPDATE B's row (0 rows visible)
        res = await s.execute(text("UPDATE leads SET name = 'pwned' WHERE id = :i"), {"i": lead_b})
        assert res.rowcount == 0


async def test_runtime_role_is_not_privileged(two_tenants):
    async with SessionLocal() as s:
        async with s.begin():
            row = (await s.execute(text(
                "SELECT current_user, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user"))).one()
        assert row.current_user == "imperion_app" and not row.rolsuper and not row.rolbypassrls
    async with SessionLocal() as s:  # runtime role has no DELETE privilege at all
        with pytest.raises(DBAPIError):
            async with s.begin():
                await s.execute(text("DELETE FROM leads"))


async def test_tenant_context_does_not_leak_through_pooled_connection(two_tenants):
    a, b, lead_a, lead_b = two_tenants
    eng = make_engine(settings.DATABASE_URL, pool_size=1, max_overflow=0)  # REAL pool, 1 connection => guaranteed reuse
    from sqlalchemy.ext.asyncio import async_sessionmaker
    sm = async_sessionmaker(eng, expire_on_commit=False)
    try:
        async with tenant_txn(a.id, sm) as s:
            assert (await s.execute(text("SELECT count(*) FROM leads"))).scalar_one() >= 1
            pid_a = (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        async with sm() as s:  # same physical connection, no context set
            async with s.begin():
                assert (await s.execute(text("SELECT pg_backend_pid()"))).scalar_one() == pid_a
                assert (await s.execute(text("SHOW app.current_tenant_id"))).scalar_one() == ""
                assert (await s.execute(text("SELECT count(*) FROM leads"))).scalar_one() == 0
        # rollback path also clears it
        with pytest.raises(RuntimeError):
            async with tenant_txn(a.id, sm):
                raise RuntimeError("boom")
        async with sm() as s:
            async with s.begin():
                assert (await s.execute(text("SELECT count(*) FROM leads"))).scalar_one() == 0
        async with tenant_txn(b.id, sm) as s:  # next tenant sees ONLY its own rows
            ids = {str(r) for r in (await s.execute(text("SELECT id FROM leads"))).scalars()}
            assert lead_b in ids and lead_a not in ids
    finally:
        await eng.dispose()


async def test_worker_code_paths_cannot_cross_tenants(two_tenants, admin, make_tenant):
    a, b, lead_a, lead_b = two_tenants
    # qualification with A's context on B's lead id: invisible
    res = await qualification.run(a.id, uuid.UUID(lead_b))
    assert res.status == "not_found"
    # delivery with A's context on B's PENDING outbox row: not claimable, B's row untouched
    _, ob_b, _ = await seed_outbox(admin, b)
    out = await outbox.deliver(a.id, ob_b)
    assert out.result == "not_claimable"
    row = await outbox_row(admin, ob_b)
    assert row["attempts"] == 0 and row["status"] == "PENDING"
