"""A - Authenticated webhook edge + idempotency under concurrency (live Postgres/Redis/worker)."""
import asyncio
import json
import time

import pytest

import app.api.webhooks as webhooks_module
from app.security import sign
from tests.integration.conftest import (
    advance_llm_chaos_slot_past, count, lead_body, llm_calls_for, mock_get, post_lead, wait_for_lead,
)

pytestmark = pytest.mark.integration


async def test_missing_or_invalid_signature_is_401_and_persists_nothing(client, make_tenant, admin):
    t = await make_tenant()
    body = lead_body()
    assert (await post_lead(client, t, body, sign_it=False)).status_code == 401
    assert (await post_lead(client, t, body, headers={"X-Imperion-Signature": "deadbeef"})).status_code == 401
    # signature computed over a DIFFERENT body must not validate (raw-bytes HMAC)
    other = sign(t.secret, json.dumps(lead_body()).encode())
    assert (await post_lead(client, t, body, headers={"X-Imperion-Signature": other})).status_code == 401
    # a signature made with another tenant's secret must not validate
    t2 = await make_tenant()
    wrong = sign(t2.secret, json.dumps(body).encode())
    assert (await post_lead(client, t, body, headers={"X-Imperion-Signature": wrong})).status_code == 401
    assert await count(admin, "SELECT count(*) FROM leads WHERE tenant_id = :t", t=t.id) == 0


async def test_unknown_tenant_is_401_not_404(client, make_tenant):
    t = await make_tenant()
    t.slug = "does-not-exist"
    assert (await post_lead(client, t, lead_body())).status_code == 401


async def test_signature_is_checked_before_payload_validation(client, make_tenant):
    t = await make_tenant()
    r = await post_lead(client, t, {"nonsense": True}, headers={"X-Imperion-Signature": "bad"})
    assert r.status_code == 401  # unauthenticated callers learn nothing about the schema


async def test_sha256_prefixed_signature_is_accepted(client, make_tenant):
    t = await make_tenant()
    body = lead_body()
    sig = "sha256=" + sign(t.secret, json.dumps(body).encode())
    assert (await post_lead(client, t, body, headers={"X-Imperion-Signature": sig})).status_code == 202


async def test_valid_then_duplicate(client, make_tenant, admin):
    t = await make_tenant()
    body = lead_body()
    r1, r2 = await post_lead(client, t, body), await post_lead(client, t, body)
    assert (r1.status_code, r2.status_code) == (202, 200)
    assert r1.json()["lead_id"] == r2.json()["lead_id"] and r2.json()["status"] == "duplicate"
    assert await count(admin, "SELECT count(*) FROM leads WHERE tenant_id = :t", t=t.id) == 1


async def test_invalid_payloads_are_clean_4xx(client, make_tenant):
    t = await make_tenant()
    assert (await post_lead(client, t, {"external_lead_id": "x", "name": "n", "email": "not-an-email"})).status_code == 422
    assert (await post_lead(client, t, {"external_lead_id": "x", "name": None, "email": "a@b.co"})).status_code == 422
    raw = b"{not json"
    r = await client.post(f"/v1/webhooks/{t.slug}/leads", content=raw, headers={"X-Imperion-Signature": sign(t.secret, raw)})
    assert r.status_code == 400
    r = await post_lead(client, t, {"name": "n", "email": "a@b.co"})  # no external id, no idempotency header
    assert r.status_code == 422


async def test_idempotency_key_header_is_the_dedup_key_when_body_has_no_id(client, make_tenant, admin):
    t = await make_tenant()
    body = {"name": "n", "email": "a@b.co", "message": "m"}
    rs = [await post_lead(client, t, body, headers={"X-Idempotency-Key": "evt-123"}) for _ in range(3)]
    assert [r.status_code for r in rs] == [202, 200, 200]
    assert await count(admin, "SELECT count(*) FROM leads WHERE tenant_id = :t AND external_lead_id = 'evt-123'", t=t.id) == 1


@pytest.mark.parametrize("n", [30, 50])
async def test_concurrent_identical_burst_creates_exactly_one_lead_one_job(n, client, make_tenant, admin, monkeypatch):
    """n identical webhooks via asyncio.gather => 1 lead row, 1 enqueue, 1 LLM call, 1 CRM delivery."""
    await advance_llm_chaos_slot_past()  # starter mock LLM is malformed on every 7th call; keep this run on the happy path
    enqueued = []
    original = webhooks_module.enqueue_qualification
    monkeypatch.setattr(webhooks_module, "enqueue_qualification",
                        lambda *a, **k: (enqueued.append(a), original(*a, **k))[1])
    t = await make_tenant()
    body = lead_body()

    started = time.perf_counter()
    responses = await asyncio.gather(*[post_lead(client, t, body) for _ in range(n)])
    elapsed_ms = (time.perf_counter() - started) * 1000
    print(f"\n[burst n={n}] all responses in {elapsed_ms:.0f} ms (in-process ASGI, NullPool)")

    codes = sorted(r.status_code for r in responses)
    assert set(codes) <= {200, 202}, codes
    assert codes.count(202) == 1 and codes.count(200) == n - 1
    assert len({r.json()["lead_id"] for r in responses}) == 1
    assert await count(admin, "SELECT count(*) FROM leads WHERE tenant_id = :t", t=t.id) == 1
    assert len(enqueued) == 1, "exactly one qualification job may be enqueued"

    lead_id = responses[0].json()["lead_id"]
    final = await wait_for_lead(client, t, lead_id)
    assert final["status"] == "DISPATCHED"
    assert await llm_calls_for(lead_id) == 1
    assert await count(admin, "SELECT count(*) FROM qualification_results WHERE tenant_id = :t", t=t.id) == 1
    assert await count(admin, "SELECT count(*) FROM outbox_events WHERE tenant_id = :t", t=t.id) == 1
    d = await mock_get(f"/mock-crm/deliveries/{final['delivery']['delivery_id']}")
    assert d["created"] == 1, "CRM must have created exactly one record"
