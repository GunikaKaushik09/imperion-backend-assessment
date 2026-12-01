import asyncio
import base64
import logging
from datetime import datetime
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from sqlalchemy import select, tuple_, update

from app.api.deps import current_tenant_id
from app.config import settings
from app.db import tenant_txn
from app.logging_config import log_event, set_log_context
from app.models import Lead, OutboxEvent, QualificationResult
from app.schemas import DeliveryOut, LeadDetail, LeadOut, LeadPage, QualificationOut
from app.tasks import enqueue_dispatch

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/v1/leads")

Status = Literal["INGESTED", "SCORED", "DISPATCH_PENDING", "DISPATCHED", "DISPATCH_FAILED", "FAILED_PERMANENT"]
Tier = Literal["HOT", "WARM", "COLD"]


def _not_found() -> HTTPException:
    return HTTPException(status_code=404, detail="Lead not found")  # identical for "other tenant" and "no such id"


def _encode(ts: datetime, lid: UUID) -> str:
    return base64.urlsafe_b64encode(f"{ts.isoformat()}|{lid}".encode()).decode()


def _decode(cursor: str) -> tuple[datetime, UUID]:
    try:
        ts, lid = base64.urlsafe_b64decode(cursor.encode()).decode().split("|")
        return datetime.fromisoformat(ts), UUID(lid)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid cursor")


@router.get("", response_model=LeadPage)
async def list_leads(
    tenant_id: UUID = Depends(current_tenant_id),
    status: Status | None = None,
    tier: Tier | None = None,
    limit: int = Query(20, ge=1, le=100),
    cursor: str | None = None,
):
    q = select(Lead).where(Lead.tenant_id == tenant_id)  # app-level filter AND RLS
    if status:
        q = q.where(Lead.status == status)
    if tier:
        q = q.where(Lead.tier == tier)
    if cursor:
        ts, lid = _decode(cursor)
        q = q.where(tuple_(Lead.created_at, Lead.id) < tuple_(ts, lid))
    q = q.order_by(Lead.created_at.desc(), Lead.id.desc()).limit(limit + 1)
    async with tenant_txn(tenant_id) as s:
        rows = list((await s.execute(q)).scalars())
    page, more = rows[:limit], len(rows) > limit
    return LeadPage(
        items=[LeadOut.model_validate(r) for r in page],
        next_cursor=_encode(page[-1].created_at, page[-1].id) if more and page else None,
    )


@router.get("/{lead_id}", response_model=LeadDetail)
async def get_lead(lead_id: UUID, tenant_id: UUID = Depends(current_tenant_id)):
    async with tenant_txn(tenant_id) as s:
        lead = (await s.execute(select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id))).scalar_one_or_none()
        if lead is None:
            raise _not_found()
        qual = (await s.execute(select(QualificationResult).where(QualificationResult.lead_id == lead_id))).scalar_one_or_none()
        ob = (await s.execute(select(OutboxEvent).where(OutboxEvent.lead_id == lead_id))).scalar_one_or_none()
        detail = LeadDetail.model_validate(lead)
        detail.qualification = QualificationOut.model_validate(qual) if qual else None
        detail.delivery = DeliveryOut.model_validate(ob) if ob else None
    return detail


@router.post("/{lead_id}/replay", status_code=202)
async def replay_delivery(lead_id: UUID, tenant_id: UUID = Depends(current_tenant_id)):
    set_log_context(lead_id=lead_id)
    async with tenant_txn(tenant_id) as s:
        lead = (await s.execute(select(Lead).where(Lead.id == lead_id, Lead.tenant_id == tenant_id))).scalar_one_or_none()
        if lead is None:
            raise _not_found()
        ob = (await s.execute(
            select(OutboxEvent).where(OutboxEvent.lead_id == lead_id, OutboxEvent.tenant_id == tenant_id).with_for_update()
        )).scalar_one_or_none()
        if ob is None or ob.status != "FAILED":
            return JSONResponse({"detail": "No failed delivery to replay for this lead"}, status_code=409)
        # Same outbox row => same delivery_id => the CRM can deduplicate. Fresh attempt budget.
        await s.execute(update(OutboxEvent).where(OutboxEvent.id == ob.id).values(
            status="PENDING", locked_until=None, next_attempt_at=_now(),
            max_attempts=ob.attempts + settings.MAX_DELIVERY_ATTEMPTS, updated_at=_now(),
        ))
        await s.execute(update(Lead).where(Lead.id == lead_id).values(status="DISPATCH_PENDING", updated_at=_now()))
        outbox_id, cid = ob.id, ob.correlation_id
    await asyncio.to_thread(enqueue_dispatch, tenant_id, outbox_id, cid)
    log_event(logger, "delivery.replay_requested", outbox_id=str(outbox_id))
    return {"status": "replay_enqueued", "lead_id": str(lead_id), "delivery_id": str(ob.delivery_id)}


def _now():
    from sqlalchemy import func
    return func.now()
