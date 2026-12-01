"""Transactional-outbox delivery to the tenant CRM.

Durability: the delivery intent (outbox_events row) is committed in the SAME transaction as the
qualification result, so a scored lead can never exist without a durable delivery record.

Claiming: a lease (`locked_until`) taken with one atomic conditional UPDATE. Two workers cannot
both claim; a crashed worker's lease simply expires. The HTTP call happens OUTSIDE any DB
transaction. Completion is a compare-and-set on `attempts` so a stale worker cannot overwrite a
newer claim's result.
"""
from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlparse
from uuid import NAMESPACE_URL, UUID, uuid5

import httpx
from sqlalchemy import text

from app.config import settings
from app.db import tenant_txn
from app.logging_config import log_event

logger = logging.getLogger(__name__)

RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}


def delivery_id_for(tenant_id: UUID, lead_id: UUID) -> UUID:
    """Deterministic: same logical delivery => same X-Delivery-ID on every retry/replay."""
    return uuid5(NAMESPACE_URL, f"imperion:delivery:{tenant_id}:{lead_id}")


def backoff_delay(attempt: int, base: float, cap: float) -> float:
    """Exponential backoff with 'equal jitter': half deterministic, half random."""
    ceiling = min(cap, base * (2 ** max(0, attempt - 1)))
    return ceiling / 2 + random.uniform(0, ceiling / 2)


def validate_crm_url(url: str) -> None:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError("CRM URL must be an absolute http(s) URL")
    allowed = [h.strip() for h in settings.CRM_ALLOWED_HOSTS.split(",") if h.strip()]
    if allowed and parsed.hostname not in allowed:
        raise ValueError("CRM host is not in CRM_ALLOWED_HOSTS")


@dataclass
class DeliveryOutcome:
    result: str  # dispatched | retry_scheduled | failed | not_claimable | lost_lease
    retry_in: float | None = None
    attempt: int | None = None


_CLAIM_SQL = text("""
UPDATE outbox_events
   SET attempts = attempts + 1,
       locked_until = now() + make_interval(secs => :lease),
       last_attempt_at = now(), updated_at = now()
 WHERE id = :id AND tenant_id = :tid AND status = 'PENDING'
   AND next_attempt_at <= now()
   AND (locked_until IS NULL OR locked_until < now())
RETURNING delivery_id, attempts, max_attempts, payload, correlation_id
""")

_FINISH_SQL = text("""
UPDATE outbox_events
   SET status = :status, locked_until = NULL, updated_at = now(),
       last_error = :error, crm_record_id = COALESCE(:crm_id, crm_record_id),
       next_attempt_at = COALESCE(:next_at, next_attempt_at),
       dispatched_at = CASE WHEN :is_done THEN now() ELSE dispatched_at END
 WHERE id = :id AND tenant_id = :tid AND status = 'PENDING' AND attempts = :attempts
""")


async def deliver(tenant_id: UUID, outbox_id: UUID, correlation_id: str | None = None) -> DeliveryOutcome:
    # 1) claim (short tenant-scoped txn)
    async with tenant_txn(tenant_id) as s:
        row = (await s.execute(
            _CLAIM_SQL, {"lease": settings.OUTBOX_LEASE_SECONDS, "id": outbox_id, "tid": tenant_id}
        )).mappings().first()
        if row is None:
            return DeliveryOutcome("not_claimable")
        tenant_url = (await s.execute(text("SELECT crm_webhook_url FROM tenants WHERE id = :t"), {"t": tenant_id})).scalar()
    attempt, max_attempts = row["attempts"], row["max_attempts"]
    delivery_id = row["delivery_id"]
    cid = correlation_id or row["correlation_id"]
    url = tenant_url or settings.MOCK_CRM_URL

    # 2) HTTP call, no DB transaction held
    status_code: int | None = None
    error: str | None = None
    crm_id: str | None = None
    kind: str  # success | duplicate | retryable | permanent
    started = time.monotonic()
    try:
        validate_crm_url(url)
        headers = {"Content-Type": "application/json", "X-Delivery-ID": str(delivery_id)}
        if cid:
            headers["X-Correlation-ID"] = cid
        async with httpx.AsyncClient(timeout=httpx.Timeout(settings.CRM_TIMEOUT_SECONDS, connect=3.0)) as client:
            resp = await client.post(url, json=row["payload"], headers=headers)
        status_code = resp.status_code
        if 200 <= status_code < 300:
            kind = "success"
            try:  # a non-JSON 2xx body must not turn a delivered lead into a "failure"
                crm_id = (resp.json() or {}).get("crm_record_id")
            except ValueError:
                crm_id = None
        elif status_code == 409:
            kind = "duplicate"  # CRM already has this X-Delivery-ID => delivered earlier
        elif status_code in RETRYABLE_STATUS:
            kind, error = "retryable", f"HTTP {status_code}"
        else:
            kind, error = "permanent", f"HTTP {status_code}"
    except ValueError as exc:
        kind, error = "permanent", f"invalid_crm_url: {exc}"
    except httpx.HTTPError as exc:
        kind, error = "retryable", f"{type(exc).__name__}"
    duration_ms = int((time.monotonic() - started) * 1000)

    # 3) record outcome (compare-and-set on attempts)
    retry_in: float | None = None
    next_at = None
    if kind in ("success", "duplicate"):
        new_status, lead_status, outcome = "DISPATCHED", "DISPATCHED", ("dispatched" if kind == "success" else "duplicate_ack")
        error = None if kind == "success" else "CRM acknowledged duplicate X-Delivery-ID (already delivered)"
    elif kind == "retryable" and attempt < max_attempts:
        new_status, lead_status, outcome = "PENDING", "DISPATCH_PENDING", "retry_scheduled"
        retry_in = backoff_delay(attempt, settings.CRM_RETRY_BASE_SECONDS, settings.CRM_RETRY_MAX_SECONDS)
        next_at = retry_in
    else:
        new_status, lead_status, outcome = "FAILED", "DISPATCH_FAILED", "failed"
        if kind == "retryable":
            error = f"{error}; attempts exhausted ({attempt}/{max_attempts})"

    async with tenant_txn(tenant_id) as s:
        res = await s.execute(_FINISH_SQL, {
            "status": new_status, "error": error, "crm_id": crm_id, "id": outbox_id, "tid": tenant_id,
            "attempts": attempt, "is_done": new_status == "DISPATCHED",
            "next_at": None if next_at is None else _now_plus(next_at),
        })
        await s.execute(text(
            "INSERT INTO delivery_attempts (tenant_id, outbox_id, attempt_no, status_code, outcome, error, duration_ms) "
            "VALUES (:t, :o, :n, :sc, :oc, :err, :ms) ON CONFLICT (outbox_id, attempt_no) DO NOTHING"
        ), {"t": tenant_id, "o": outbox_id, "n": attempt, "sc": status_code, "oc": outcome, "err": error, "ms": duration_ms})
        if res.rowcount == 0:
            log_event(logger, "outbox.lost_lease", logging.WARNING, outbox_id=str(outbox_id), attempt=attempt)
            return DeliveryOutcome("lost_lease", attempt=attempt)
        await s.execute(text(
            "UPDATE leads SET status = :st, updated_at = now() "
            "WHERE id = (SELECT lead_id FROM outbox_events WHERE id = :o) AND tenant_id = :t"
        ), {"st": lead_status, "o": outbox_id, "t": tenant_id})

    level = logging.INFO if outcome in ("dispatched", "duplicate_ack") else logging.WARNING
    log_event(logger, f"outbox.{outcome}", level, outbox_id=str(outbox_id), attempt=attempt,
              status_code=status_code, duration_ms=duration_ms, delivery_id=str(delivery_id))
    result = {"dispatched": "dispatched", "duplicate_ack": "dispatched",
              "retry_scheduled": "retry_scheduled", "failed": "failed"}[outcome]
    return DeliveryOutcome(result, retry_in=retry_in, attempt=attempt)


def _now_plus(seconds: float):
    from datetime import datetime, timedelta, timezone
    return datetime.now(timezone.utc) + timedelta(seconds=seconds)
