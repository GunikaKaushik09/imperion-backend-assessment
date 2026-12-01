"""Celery tasks. Payloads are small JSON: tenant_id + entity id + correlation_id.
Tenant context is re-established explicitly inside each task (SET LOCAL in its own txn)."""
from __future__ import annotations

import asyncio
import logging
from typing import Any
from uuid import UUID

from celery.exceptions import SoftTimeLimitExceeded
from celery.signals import setup_logging as celery_setup_logging
from celery.signals import task_postrun, task_prerun
from sqlalchemy import text

from app.celery_app import celery_app
from app.config import settings
from app.db import system_txn
from app.logging_config import clear_log_context, log_event, set_log_context, setup_logging
from app.services import outbox, qualification
from app.services.llm import TransientLLMError
from app.services.outbox import backoff_delay

logger = logging.getLogger(__name__)
TASK_LIMITS = dict(soft_time_limit=30, time_limit=45, acks_late=True, reject_on_worker_lost=True)


@celery_setup_logging.connect
def _configure_logging(**_: Any) -> None:
    setup_logging(settings.LOG_LEVEL)


@task_prerun.connect
def _bind_context(task=None, kwargs=None, **_: Any) -> None:
    kwargs = kwargs or {}
    clear_log_context()
    set_log_context(
        correlation_id=kwargs.get("correlation_id") or (getattr(task.request, "correlation_id_hdr", None) if task else None),
        tenant_id=kwargs.get("tenant_id"),
        lead_id=kwargs.get("lead_id"),
    )


@task_postrun.connect
def _unbind_context(**_: Any) -> None:
    clear_log_context()


# ---- enqueue helpers (called from the API after the DB commit) -------------------------------
def enqueue_qualification(tenant_id: UUID | str, lead_id: UUID | str, correlation_id: str | None, countdown: float = 0) -> None:
    qualify_lead.apply_async(
        kwargs={"tenant_id": str(tenant_id), "lead_id": str(lead_id), "correlation_id": correlation_id},
        headers={"correlation_id_hdr": correlation_id}, countdown=countdown,
    )


def enqueue_dispatch(tenant_id: UUID | str, outbox_id: UUID | str, correlation_id: str | None, countdown: float = 0) -> None:
    dispatch_outbox.apply_async(
        kwargs={"tenant_id": str(tenant_id), "outbox_id": str(outbox_id), "correlation_id": correlation_id},
        headers={"correlation_id_hdr": correlation_id}, countdown=countdown,
    )


# ---- tasks ---------------------------------------------------------------------------------
@celery_app.task(bind=True, name="qualify_lead", max_retries=settings.LLM_MAX_TRANSIENT_RETRIES, **TASK_LIMITS)
def qualify_lead(self, tenant_id: str, lead_id: str, correlation_id: str | None = None):
    tid, lid = UUID(tenant_id), UUID(lead_id)
    try:
        result = asyncio.run(qualification.run(tid, lid))
    except (TransientLLMError, SoftTimeLimitExceeded) as exc:
        if self.request.retries >= self.max_retries:
            asyncio.run(qualification.mark_failed_permanent(
                tid, lid, "transient_exhausted", f"gave up after {self.request.retries + 1} attempts",
                {"attempts": self.request.retries + 1, "last_error": str(exc)[:300]},
            ))
            return "failed_permanent"
        delay = backoff_delay(self.request.retries + 1, settings.LLM_RETRY_BASE_SECONDS, settings.LLM_RETRY_MAX_SECONDS)
        log_event(logger, "qualification.retry_scheduled", logging.WARNING, retry_in=round(delay, 2), error=str(exc)[:200])
        raise self.retry(exc=exc, countdown=delay)
    if result.outbox_id is not None:
        enqueue_dispatch(tid, result.outbox_id, correlation_id)
    return result.status


@celery_app.task(bind=True, name="dispatch_outbox", max_retries=0, **TASK_LIMITS)
def dispatch_outbox(self, tenant_id: str, outbox_id: str, correlation_id: str | None = None):
    tid, oid = UUID(tenant_id), UUID(outbox_id)
    outcome = asyncio.run(outbox.deliver(tid, oid, correlation_id))
    if outcome.result == "retry_scheduled" and outcome.retry_in is not None:
        enqueue_dispatch(tid, oid, correlation_id, countdown=outcome.retry_in)
    return outcome.result


async def _reconcile() -> dict[str, int]:
    async with system_txn() as s:
        rows = (await s.execute(
            text("SELECT kind, tenant_id, entity_id, correlation_id FROM find_stale_work(:sla, :lim)"),
            {"sla": settings.RECONCILE_SLA_SECONDS, "lim": settings.RECONCILE_BATCH_SIZE},
        )).all()
    counts = {"outbox": 0, "lead_ingested": 0}
    for kind, tenant_id, entity_id, cid in rows:
        # Re-enqueueing is safe to repeat: both tasks are idempotent and the outbox claim is atomic.
        if kind == "outbox":
            enqueue_dispatch(tenant_id, entity_id, cid)
        else:
            enqueue_qualification(tenant_id, entity_id, cid)
        counts[kind] += 1
    return counts


@celery_app.task(name="reconcile_stale_work", soft_time_limit=30, time_limit=45)
def reconcile_stale_work() -> dict[str, int]:
    counts = asyncio.run(_reconcile())
    if any(counts.values()):
        log_event(logger, "reconcile.re_enqueued", logging.WARNING, **counts)
    return counts
