"""F - health, correlation ids, structured logs, pagination/filtering."""
import io
import json
import logging
import uuid

import pytest
from sqlalchemy import text

from app.logging_config import JsonFormatter
from tests.integration.conftest import api_headers, lead_body, post_lead, wait_for_lead

pytestmark = pytest.mark.integration


async def test_deep_readiness_checks_postgres_redis_and_a_live_worker(client):
    r = await client.get("/health/ready")
    body = r.json()
    assert r.status_code == 200 and body["status"] == "ready"
    assert body["checks"]["postgres"] == "ok" and body["checks"]["redis"] == "ok"
    assert body["checks"]["celery_worker"].startswith("ok")


async def test_readiness_fails_when_a_dependency_is_down(client, monkeypatch):
    import app.api.health as health
    async def boom():
        raise RuntimeError("down")
    monkeypatch.setattr(health, "_check_redis", boom)
    r = await client.get("/health/ready")
    assert r.status_code == 503 and r.json()["checks"]["redis"].startswith("fail")


async def test_correlation_id_accepted_generated_and_persisted(client, make_tenant, admin):
    t = await make_tenant()
    r = await post_lead(client, t, lead_body(), headers={"X-Correlation-ID": "my-corr-42"})
    assert r.headers["x-correlation-id"] == "my-corr-42"
    r2 = await post_lead(client, t, lead_body())
    generated = r2.headers["x-correlation-id"]
    assert uuid.UUID(generated)
    r3 = await post_lead(client, t, lead_body(), headers={"X-Correlation-ID": "bad id with spaces\n"})
    assert r3.headers["x-correlation-id"] != "bad id with spaces\n"  # unsafe values replaced
    detail = (await client.get(f"/v1/leads/{r.json()['lead_id']}", headers=api_headers(t))).json()
    assert detail["correlation_id"] == "my-corr-42"


async def test_json_logs_have_required_fields_and_leak_nothing(client, make_tenant):
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.addHandler(handler)
    old = root.level
    root.setLevel(logging.INFO)
    try:
        t = await make_tenant()
        body = lead_body(message="my secret plan 12345")
        r = await post_lead(client, t, body, headers={"X-Correlation-ID": "log-corr-1"})
        await post_lead(client, t, body, headers={"X-Imperion-Signature": "forged-signature-value"})
        await client.get("/v1/leads", headers=api_headers(t))
    finally:
        root.removeHandler(handler)
        root.setLevel(old)
    lines = [json.loads(x) for x in stream.getvalue().splitlines() if x.strip()]
    assert lines
    for entry in lines:
        for key in ("timestamp", "level", "correlation_id", "tenant_id", "lead_id", "event"):
            assert key in entry
    events = {e["event"] for e in lines}
    assert {"lead.ingested", "webhook.rejected", "http.request"} <= events
    ingested = next(e for e in lines if e["event"] == "lead.ingested")
    assert ingested["correlation_id"] == "log-corr-1" and ingested["tenant_id"] == str(t.id) and ingested["lead_id"] == r.json()["lead_id"]
    blob = stream.getvalue()
    for forbidden in (t.secret, t.api_key, "forged-signature-value", "lead@example.test", "my secret plan"):
        assert forbidden not in blob


async def test_list_pagination_and_filters(client, make_tenant, admin):
    t = await make_tenant()
    ids = []
    async with admin.begin() as c:
        for i in range(5):
            lid = uuid.uuid4()
            ids.append(str(lid))
            await c.execute(text(
                "INSERT INTO leads (id, tenant_id, external_lead_id, name, email, raw_payload, status, tier, created_at) "
                "VALUES (:i, :t, :e, 'n', 'e@e.ee', '{}', :s, :tier, now() + (:n || ' seconds')::interval)"),
                {"i": lid, "t": t.id, "e": f"p{i}", "s": "DISPATCHED" if i % 2 == 0 else "DISPATCH_FAILED",
                 "tier": "HOT" if i < 3 else "COLD", "n": str(i)})
    seen, cursor = [], None
    while True:
        params = {"limit": 2, **({"cursor": cursor} if cursor else {})}
        page = (await client.get("/v1/leads", params=params, headers=api_headers(t))).json()
        seen += [i["id"] for i in page["items"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == list(reversed(ids))  # newest first, no gaps, no duplicates
    only = (await client.get("/v1/leads", params={"status": "DISPATCH_FAILED"}, headers=api_headers(t))).json()["items"]
    assert {i["external_lead_id"] for i in only} == {"p1", "p3"}
    both = (await client.get("/v1/leads", params={"status": "DISPATCHED", "tier": "HOT"}, headers=api_headers(t))).json()["items"]
    assert {i["external_lead_id"] for i in both} == {"p0", "p2"}
    assert (await client.get("/v1/leads", params={"status": "BOGUS"}, headers=api_headers(t))).status_code == 422
    assert (await client.get("/v1/leads", params={"cursor": "garbage"}, headers=api_headers(t))).status_code == 400
