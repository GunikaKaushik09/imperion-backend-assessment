import logging
import re
import time
from uuid import uuid4

from fastapi import FastAPI

from app.api import health, leads, webhooks
from app.config import settings
from app.logging_config import clear_log_context, correlation_id_var, log_event, setup_logging

setup_logging(settings.LOG_LEVEL)
logger = logging.getLogger("app.http")
_CID_OK = re.compile(r"^[A-Za-z0-9._\-:]{1,100}$")


class CorrelationMiddleware:
    """Pure-ASGI (no BaseHTTPMiddleware overhead): accept or generate X-Correlation-ID,
    expose it to handlers (request.state) and logs, echo it in the response."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        incoming = dict(scope["headers"]).get(b"x-correlation-id", b"").decode("latin-1")
        cid = incoming if _CID_OK.match(incoming) else str(uuid4())
        scope.setdefault("state", {})["correlation_id"] = cid
        clear_log_context()
        correlation_id_var.set(cid)
        started, status = time.monotonic(), 500

        async def send_wrapper(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                message.setdefault("headers", []).append((b"x-correlation-id", cid.encode()))
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            log_event(logger, "http.request", method=scope["method"], path=scope["path"],
                      status=status, duration_ms=round((time.monotonic() - started) * 1000, 1))
            clear_log_context()


app = FastAPI(title="Imperion Lead Ingestion & Qualification API", version="1.0.0")
app.add_middleware(CorrelationMiddleware)
app.include_router(webhooks.router)
app.include_router(leads.router)
app.include_router(health.router)


@app.get("/health")
async def health_live() -> dict[str, str]:
    return {"status": "booted"}  # liveness only; use /health/ready for dependencies
