"""Structured JSON logging shared by FastAPI and Celery.

Every record carries: timestamp, level, correlation_id, tenant_id, lead_id, event.
Context values live in contextvars so they follow the request / task without being
threaded through every call. Secrets and PII-ish keys are dropped by the formatter.
"""
from __future__ import annotations

import json
import logging
import sys
from contextvars import ContextVar
from datetime import datetime, timezone
from typing import Any

correlation_id_var: ContextVar[str | None] = ContextVar("correlation_id", default=None)
tenant_id_var: ContextVar[str | None] = ContextVar("tenant_id", default=None)
lead_id_var: ContextVar[str | None] = ContextVar("lead_id", default=None)

_REDACT_KEYS = {
    "secret", "webhook_secret", "signature", "authorization", "api_key", "x-api-key",
    "password", "token", "email", "message", "payload", "raw_payload",
}


def set_log_context(
    *, correlation_id: str | None = None, tenant_id: Any = None, lead_id: Any = None
) -> None:
    if correlation_id is not None:
        correlation_id_var.set(correlation_id)
    if tenant_id is not None:
        tenant_id_var.set(str(tenant_id))
    if lead_id is not None:
        lead_id_var.set(str(lead_id))


def clear_log_context() -> None:
    correlation_id_var.set(None)
    tenant_id_var.set(None)
    lead_id_var.set(None)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "correlation_id": correlation_id_var.get(),
            "tenant_id": tenant_id_var.get(),
            "lead_id": lead_id_var.get(),
            "event": getattr(record, "event", record.name),
            "logger": record.name,
        }
        fields = getattr(record, "fields", None) or {}
        for key, value in fields.items():
            if key.lower() in _REDACT_KEYS:
                continue
            if doc.get(key) is None:
                doc[key] = value
        if not hasattr(record, "event"):
            doc["message"] = record.getMessage()
        if record.exc_info and record.exc_info[0] is not None:
            doc["exception"] = f"{record.exc_info[0].__name__}: {record.exc_info[1]}"
        return json.dumps(doc, default=str)


def log_event(logger: logging.Logger, event: str, level: int = logging.INFO, **fields: Any) -> None:
    logger.log(level, event, extra={"event": event, "fields": fields})


def setup_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    if any(getattr(h, "_imperion_json", False) for h in root.handlers):
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    handler._imperion_json = True  # type: ignore[attr-defined]
    root.handlers = [handler]
    root.setLevel(level)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # default INFO logs full URLs per request
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "celery", "celery.app.trace"):
        lg = logging.getLogger(name)
        lg.handlers = []
        lg.propagate = True
