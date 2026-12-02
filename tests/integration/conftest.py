"""Fixtures for Docker-backed integration tests. Nothing here mocks Postgres, Redis or Celery."""
import asyncio
import json
import time
import uuid
from sqlalchemy.exc import DBAPIError
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.main import app
from app.security import hash_api_key, sign

MOCK_BASE = "{0.scheme}://{0.netloc}".format(urlparse(settings.MOCK_CRM_URL))
TERMINAL = {"DISPATCHED", "DISPATCH_FAILED", "FAILED_PERMANENT"}


@dataclass
class Tenant:
    id: uuid.UUID
    slug: str
    secret: str
    api_key: str
    crm_url: str | None


@pytest.fixture(scope="session", autouse=True)
def stack_ready():
    """Wait (up to 120s) for /health/ready: Postgres + Redis + at least one Celery worker."""
    async def probe():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            return (await c.get("/health/ready")).status_code
    deadline = time.time() + 120
    last = None
    while time.time() < deadline:
        try:
            last = asyncio.new_event_loop().run_until_complete(probe())
            if last == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)
        time.sleep(2)
    pytest.fail(f"stack never became ready: {last}")


@pytest_asyncio.fixture
async def admin():
    eng = create_async_engine(settings.DATABASE_ADMIN_URL, poolclass=NullPool)
    yield eng
    await eng.dispose()


@pytest_asyncio.fixture
async def client():
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t", timeout=30) as c:
        yield c


@pytest_asyncio.fixture
async def make_tenant(admin):
    created: list[uuid.UUID] = []

    async def _make(crm_url: str | None = "default") -> Tenant:
        t = Tenant(uuid.uuid4(), f"t-{uuid.uuid4().hex[:10]}", uuid.uuid4().hex, "key-" + uuid.uuid4().hex,
                   settings.MOCK_CRM_URL if crm_url == "default" else crm_url)
        async with admin.begin() as c:
            await c.execute(text(
                "INSERT INTO tenants (id, slug, name, webhook_secret, api_key_hash, crm_webhook_url) "
                "VALUES (:i, :s, :n, :w, :h, :u)"),
                {"i": t.id, "s": t.slug, "n": t.slug, "w": t.secret, "h": hash_api_key(t.api_key), "u": t.crm_url})
        created.append(t.id)
        return t

    yield _make
    for tid in created:
        last = None
        for attempt in range(8):  # a worker may still be writing this tenant's rows -> deadlock victim; retry
            try:
                async with admin.begin() as c:
                    await c.execute(text("DELETE FROM tenants WHERE id = :i"), {"i": tid})
                last = None
                break
            except DBAPIError as exc:
                last = exc
                await asyncio.sleep(0.5 * (attempt + 1))
        if last is not None:
            raise last


def lead_body(external_id: str | None = None, message: str = "Interested in pricing", **extra) -> dict:
    return {"external_lead_id": external_id or uuid.uuid4().hex, "name": "Test Lead", "company": "Acme",
            "email": "lead@example.test", "message": message, **extra}


async def post_lead(client, tenant: Tenant, body: dict, *, headers: dict | None = None, sign_it: bool = True):
    raw = json.dumps(body).encode()
    h = {"Content-Type": "application/json", **(headers or {})}
    if sign_it:
        h.setdefault("X-Imperion-Signature", sign(tenant.secret, raw))
    return await client.post(f"/v1/webhooks/{tenant.slug}/leads", content=raw, headers=h)


def api_headers(tenant: Tenant) -> dict:
    return {"X-API-Key": tenant.api_key}


async def wait_for(predicate, timeout=45.0, interval=0.4):
    deadline = time.time() + timeout
    value = None
    while time.time() < deadline:
        value = await predicate()
        if value:
            return value
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s (last value: {value!r})")


async def wait_for_lead(client, tenant: Tenant, lead_id: str, statuses=TERMINAL, timeout=45.0) -> dict:
    async def check():
        r = await client.get(f"/v1/leads/{lead_id}", headers=api_headers(tenant))
        return r.json() if r.status_code == 200 and r.json()["status"] in statuses else None
    return await wait_for(check, timeout)


async def mock_get(path: str) -> dict:
    async with httpx.AsyncClient(timeout=5) as c:
        return (await c.get(MOCK_BASE + path)).json()


async def llm_calls_for(lead_id: str) -> int:
    return (await mock_get("/mock-llm/stats"))["by_lead"].get(lead_id, 0)


async def advance_llm_chaos_slot_to_next() -> None:
    """The starter mock LLM returns malformed JSON on every 7th call (global counter).
    Send throwaway calls so the NEXT call is (or is not) that 7th call, deterministically."""
    async with httpx.AsyncClient(timeout=5) as c:
        while (await mock_get("/mock-llm/stats"))["total"] % 7 != 6:
            await c.post(MOCK_BASE + "/mock-llm/qualify",
                         json={"lead_id": "throwaway", "name": "x", "company": "x", "email": "x@x.xx", "message": "x"})


async def advance_llm_chaos_slot_past() -> None:
    """Make sure the next call is NOT the 7th (so happy-path tests see exactly 1 LLM call)."""
    async with httpx.AsyncClient(timeout=5) as c:
        while (await mock_get("/mock-llm/stats"))["total"] % 7 == 6:
            await c.post(MOCK_BASE + "/mock-llm/qualify",
                         json={"lead_id": "throwaway", "name": "x", "company": "x", "email": "x@x.xx", "message": "x"})


async def count(admin, sql: str, **params) -> int:
    async with admin.connect() as c:
        return (await c.execute(text(sql), params)).scalar_one()


async def seed_outbox(admin, tenant: Tenant, *, attempts: int = 0, max_attempts: int = 6, stale: bool = True,
                      lease: str = "none", status: str = "PENDING", message: str = "seeded") -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """Insert a scored lead + outbox row directly (as the owner), WITHOUT enqueueing anything.
    Used to simulate crash states: stale pending work, expired lease, active lease."""
    from app.services.outbox import delivery_id_for
    lead_id, outbox_id = uuid.uuid4(), uuid.uuid4()
    delivery_id = delivery_id_for(tenant.id, lead_id)
    age = "interval '10 minutes'" if stale else "interval '0 seconds'"
    lock = {"none": "NULL", "expired": "now() - interval '2 minutes'", "active": "now() + interval '5 minutes'"}[lease]
    payload = {"lead_id": str(lead_id), "tenant_id": str(tenant.id), "name": "Seed", "email": "seed@example.test",
               "message": message, "notes": [], "qualification": {"score": 85, "tier": "HOT"}}
    async with admin.begin() as c:
        await c.execute(text(
            f"INSERT INTO leads (id, tenant_id, external_lead_id, name, email, raw_payload, status, tier, score, created_at, updated_at) "
            f"VALUES (:l, :t, :e, 'Seed', 'seed@example.test', '{{}}', 'DISPATCH_PENDING', 'HOT', 85, now() - {age}, now() - {age})"),
            {"l": lead_id, "t": tenant.id, "e": uuid.uuid4().hex})
        await c.execute(text(
            f"INSERT INTO outbox_events (id, tenant_id, lead_id, delivery_id, payload, status, attempts, max_attempts, "
            f"locked_until, created_at, updated_at, next_attempt_at) VALUES (:o, :t, :l, :d, CAST(:p AS jsonb), :s, :a, :m, "
            f"{lock}, now() - {age}, now() - {age}, now() - {age})"),
            {"o": outbox_id, "t": tenant.id, "l": lead_id, "d": delivery_id, "p": json.dumps(payload), "s": status, "a": attempts, "m": max_attempts})
    return lead_id, outbox_id, delivery_id


async def outbox_row(admin, outbox_id) -> dict:
    async with admin.connect() as c:
        return dict((await c.execute(text("SELECT * FROM outbox_events WHERE id = :i"), {"i": outbox_id})).mappings().one())


async def attempts_rows(admin, outbox_id) -> list[dict]:
    async with admin.connect() as c:
        rows = await c.execute(text("SELECT attempt_no, status_code, outcome FROM delivery_attempts WHERE outbox_id = :i ORDER BY attempt_no"), {"i": outbox_id})
        return [dict(r) for r in rows.mappings()]
