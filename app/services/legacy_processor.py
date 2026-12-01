"""Legacy lead processor — audited and refactored (see ARCHITECTURE.md §9).

The original module parsed a webhook, looked up the tenant, upserted the lead and then
synchronously POSTed to the CRM with `requests`. Responsibilities now live here / elsewhere:

  parse + validate payload ........ parse_lead_payload()        (here, strict Pydantic)
  persist lead (idempotent) ....... ingest_lead()               (here, INSERT .. ON CONFLICT)
  build CRM body .................. build_crm_payload()         (here, explicit notes load)
  forward to CRM .................. app/services/outbox.py      (durable outbox + retries)
  public entry point (compat) ..... process_legacy_lead_forward() (thin shim, same signature)
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import set_tenant
from app.logging_config import log_event
from app.models import Lead
from app.schemas import LeadPayload

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class IngestResult:
    lead_id: UUID
    created: bool


def parse_lead_payload(raw: dict[str, Any], idempotency_key: str | None = None) -> LeadPayload:
    """Raises ValueError (never a 500) on invalid input. external_lead_id falls back to the
    X-Idempotency-Key header when the body does not carry one."""
    try:
        payload = LeadPayload.model_validate(raw)
    except ValidationError as exc:
        raise ValueError("; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())) from exc
    if not payload.external_lead_id:
        if not idempotency_key or not idempotency_key.strip():
            raise ValueError("external_lead_id or X-Idempotency-Key is required")
        payload = payload.model_copy(update={"external_lead_id": idempotency_key.strip()[:255]})
    return payload


async def ingest_lead(
    session: AsyncSession,
    tenant_id: UUID,
    payload: LeadPayload,
    raw: dict[str, Any],
    *,
    correlation_id: str | None = None,
    idempotency_key: str | None = None,
) -> IngestResult:
    """Race-free idempotent insert. The DB's UNIQUE(tenant_id, external_lead_id) arbitrates:
    exactly one concurrent caller gets `created=True`; everyone else gets the existing id.
    Existing rows are NEVER overwritten by a duplicate delivery."""
    stmt = (
        pg_insert(Lead)
        .values(
            id=uuid4(), tenant_id=tenant_id, external_lead_id=payload.external_lead_id,
            idempotency_key=idempotency_key, name=payload.name, company=payload.company,
            email=payload.email, message=payload.message, source=payload.source,
            raw_payload=raw, status="INGESTED", correlation_id=correlation_id,
        )
        .on_conflict_do_nothing(constraint="uq_leads_tenant_external")
        .returning(Lead.id)
    )
    new_id = (await session.execute(stmt)).scalar_one_or_none()
    if new_id is not None:
        return IngestResult(new_id, True)
    existing = (
        await session.execute(
            select(Lead.id).where(
                Lead.tenant_id == tenant_id, Lead.external_lead_id == payload.external_lead_id
            )
        )
    ).scalar_one()
    return IngestResult(existing, False)


def build_crm_payload(lead: Lead, notes: list[str], qualification: dict[str, Any]) -> dict[str, Any]:
    """Body sent to the CRM. `notes` is loaded by an explicit query by the caller — touching
    `lead.notes` here would be an implicit async lazy-load (MissingGreenlet)."""
    return {
        "lead_id": str(lead.id),
        "external_lead_id": lead.external_lead_id,
        "tenant_id": str(lead.tenant_id),
        "name": lead.name,
        "company": lead.company,
        "email": lead.email,
        "message": lead.message,
        "notes": notes,
        "qualification": qualification,
    }


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Backwards-compatible entry point (same signature as the original).

    Behavioural changes (all intentional, see audit): validates strictly (ValueError on bad
    input), is tenant-scoped + idempotent, and DOES NOT call the CRM inline — `forwarded` is
    False and `queued` tells the caller whether a qualification job must be enqueued
    (only for the one caller that created the row). The caller owns the transaction.
    """
    payload = parse_lead_payload(raw_payload)
    await set_tenant(session, tenant_id)
    result = await ingest_lead(session, tenant_id, payload, raw_payload, correlation_id=correlation_id)
    log_event(logger, "lead.ingested" if result.created else "lead.duplicate", lead_id=str(result.lead_id))
    return {
        "lead_id": str(result.lead_id),
        "external_lead_id": payload.external_lead_id,
        "created": result.created,
        "queued": result.created,
        "forwarded": False,
        "crm_response": None,
    }
