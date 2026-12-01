import asyncio

import redis.asyncio as aioredis
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.celery_app import celery_app
from app.config import settings
from app.db import system_txn

router = APIRouter()


async def _check_db() -> str:
    async with system_txn() as s:
        await asyncio.wait_for(s.execute(text("SELECT 1")), 2)
    return "ok"


async def _check_redis() -> str:
    client = aioredis.from_url(settings.REDIS_URL, socket_connect_timeout=2, socket_timeout=2)
    try:
        await client.ping()
    finally:
        await client.aclose()
    return "ok"


async def _check_worker() -> str:
    replies = await asyncio.to_thread(lambda: celery_app.control.inspect(timeout=1.5).ping())
    if not replies:
        raise RuntimeError("no celery worker responded to ping")
    return f"ok ({len(replies)} worker(s))"


@router.get("/health/ready")
async def ready():
    names = ("postgres", "redis", "celery_worker")
    results = await asyncio.gather(_check_db(), _check_redis(), _check_worker(), return_exceptions=True)
    checks = {n: (r if isinstance(r, str) else f"fail: {type(r).__name__}") for n, r in zip(names, results)}
    ok = all(isinstance(r, str) for r in results)
    return JSONResponse({"status": "ready" if ok else "not_ready", "checks": checks}, status_code=200 if ok else 503)
