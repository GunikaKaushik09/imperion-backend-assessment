"""Measure webhook-edge latency against a RUNNING api (default http://localhost:8000).
Seeds one tenant via DATABASE_ADMIN_URL, sends N sequential signed, unique leads, prints percentiles.
Usage: python -m scripts.measure_edge_latency [N] [BASE_URL]"""
import asyncio, json, statistics, sys, time, uuid

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.security import hash_api_key, sign


async def main(n: int, base: str) -> None:
    eng = create_async_engine(settings.DATABASE_ADMIN_URL, poolclass=NullPool)
    slug, secret = "lat-" + uuid.uuid4().hex[:8], uuid.uuid4().hex
    async with eng.begin() as c:
        await c.execute(text("INSERT INTO tenants (slug,name,webhook_secret,api_key_hash) VALUES (:s,:s,:w,:h)"),
                        {"s": slug, "w": secret, "h": hash_api_key(secret)})
    times = []
    async with httpx.AsyncClient(base_url=base, timeout=10) as c:
        for i in range(n + 10):  # first 10 are warm-up
            raw = json.dumps({"external_lead_id": uuid.uuid4().hex, "name": "L", "email": "l@e.test", "message": "hi"}).encode()
            t0 = time.perf_counter()
            r = await c.post(f"/v1/webhooks/{slug}/leads", content=raw, headers={"X-Imperion-Signature": sign(secret, raw)})
            dt = (time.perf_counter() - t0) * 1000
            assert r.status_code == 202, r.text
            if i >= 10:
                times.append(dt)
    q = statistics.quantiles(times, n=100)
    print(f"n={n} p50={statistics.median(times):.1f}ms p95={q[94]:.1f}ms p99={q[98]:.1f}ms max={max(times):.1f}ms")
    async with eng.begin() as c:
        await c.execute(text("DELETE FROM tenants WHERE slug = :s"), {"s": slug})

asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 200, sys.argv[2] if len(sys.argv) > 2 else "http://localhost:8000"))
