"""Async lead qualification: INGESTED -> (LLM) -> qualification_results + outbox, atomically."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.config import settings
from app.db import tenant_txn
from app.logging_config import log_event
from app.models import Lead, LeadNote, OutboxEvent, QualificationResult
from app.services import llm
from app.services.legacy_processor import build_crm_payload
from app.services.outbox import delivery_id_for

logger = logging.getLogger(__name__)


@dataclass
class QualifyResult:
    status: str  # scored | skipped | not_found | failed_permanent
    outbox_id: UUID | None = None


async def run(tenant_id: UUID, lead_id: UUID) -> QualifyResult:
    # 1) read (tenant-scoped; a lead of another tenant is simply invisible => not_found)
    async with tenant_txn(tenant_id) as s:
        lead = (await s.execute(select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id))).scalar_one_or_none()
        if lead is None:
            return QualifyResult("not_found")
        if lead.status != "INGESTED":
            return QualifyResult("skipped")  # redelivered task: already processed
        lead_view = {
            "lead_id": str(lead.id), "name": lead.name, "company": lead.company,
            "email": lead.email, "message": lead.message, "source": lead.source,
        }

    # 2) LLM call, no transaction held
    try:
        output, calls = await llm.qualify(lead_view)
    except llm.LLMError as exc:
        if isinstance(exc, llm.TransientLLMError):
            raise  # the Celery task decides retry vs. give-up
        await mark_failed_permanent(tenant_id, lead_id, exc.category, str(exc), exc.details)
        return QualifyResult("failed_permanent")

    # 3) commit result + outbox atomically; guarded so a duplicate task changes nothing
    async with tenant_txn(tenant_id) as s:
        lead = (await s.execute(
            select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id).with_for_update()
        )).scalar_one_or_none()
        if lead is None or lead.status != "INGESTED":
            return QualifyResult("skipped")
        notes = list((await s.execute(
            select(LeadNote.content).where(LeadNote.lead_id == lead_id, LeadNote.tenant_id == tenant_id).order_by(LeadNote.created_at)
        )).scalars())
        qual = output.model_dump()
        await s.execute(pg_insert(QualificationResult).values(
            tenant_id=tenant_id, lead_id=lead_id, llm_attempts=calls, provider=settings.LLM_PROVIDER, **qual,
        ).on_conflict_do_nothing(index_elements=["lead_id"]))
        outbox_id = (await s.execute(pg_insert(OutboxEvent).values(
            tenant_id=tenant_id, lead_id=lead_id, delivery_id=delivery_id_for(tenant_id, lead_id),
            payload=build_crm_payload(lead, notes, qual), status="PENDING",
            max_attempts=settings.MAX_DELIVERY_ATTEMPTS, correlation_id=lead.correlation_id,
        ).on_conflict_do_nothing(index_elements=["lead_id"]).returning(OutboxEvent.id))).scalar_one_or_none()
        if outbox_id is None:
            outbox_id = (await s.execute(select(OutboxEvent.id).where(OutboxEvent.lead_id == lead_id))).scalar_one()
        # SCORED and DISPATCH_PENDING are committed together (see ARCHITECTURE.md §6)
        lead.status, lead.tier, lead.score = "DISPATCH_PENDING", output.tier, output.score
        await s.execute(update(Lead).where(Lead.id == lead_id).values(updated_at=_now()))
    log_event(logger, "lead.qualified", tier=output.tier, score=output.score, llm_calls=calls, outbox_id=str(outbox_id))
    return QualifyResult("scored", outbox_id)


async def mark_failed_permanent(tenant_id: UUID, lead_id: UUID, category: str, message: str, details: dict[str, Any] | None = None) -> None:
    diagnostics = {"category": category, "message": message, **(details or {})}
    async with tenant_txn(tenant_id) as s:
        await s.execute(
            update(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id, Lead.status == "INGESTED")
            .values(status="FAILED_PERMANENT", failure_details=diagnostics, updated_at=_now())
        )
    log_event(logger, "lead.failed_permanent", logging.ERROR, category=category, diagnostics=diagnostics)


def _now():
    from sqlalchemy import func
    return func.now()
