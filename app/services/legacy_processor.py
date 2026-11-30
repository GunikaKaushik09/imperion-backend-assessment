import logging
from typing import Any
from uuid import UUID

import requests
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.models import Lead, Tenant

logger = logging.getLogger(__name__)


async def process_legacy_lead_forward(
    session: AsyncSession,
    tenant_id: UUID,
    raw_payload: dict[str, Any],
    correlation_id: str | None = None,
) -> dict[str, Any]:
    """Parse an inbound webhook payload, persist the lead, and forward to the CRM."""
    external_lead_id = str(raw_payload.get("external_lead_id", "")).strip()
    email = str(raw_payload.get("email", "")).strip()
    if not external_lead_id or not email:
        raise ValueError("Payload must include external_lead_id and email")

    tenant_result = await session.execute(
        select(Tenant).where(Tenant.id == tenant_id)
    )
    tenant = tenant_result.scalar_one_or_none()
    if tenant is None:
        raise ValueError(f"Unknown tenant: {tenant_id}")

    target_crm_url = tenant.crm_webhook_url or settings.MOCK_CRM_URL

    existing_result = await session.execute(
        select(Lead).where(Lead.external_lead_id == external_lead_id)
    )
    lead = existing_result.scalar_one_or_none()

    if lead is None:
        lead = Lead(
            tenant_id=tenant_id,
            external_lead_id=external_lead_id,
            name=str(raw_payload.get("name", "")).strip(),
            company=str(raw_payload.get("company", "")).strip(),
            email=email,
            message=str(raw_payload.get("message", "")).strip(),
            status="INGESTED",
        )
        session.add(lead)
    else:
        lead.name = str(raw_payload.get("name", lead.name)).strip()
        lead.company = str(raw_payload.get("company", lead.company)).strip()
        lead.email = email
        lead.message = str(raw_payload.get("message", lead.message)).strip()

    await session.flush()
    lead_id_str = str(lead.id)
    await session.commit()

    note_entries = [note.content for note in lead.notes]
    outbound_payload = {
        "lead_id": lead_id_str,
        "external_lead_id": external_lead_id,
        "tenant_id": str(tenant_id),
        "name": raw_payload.get("name", ""),
        "company": raw_payload.get("company", ""),
        "email": email,
        "message": raw_payload.get("message", ""),
        "notes": note_entries,
    }

    headers = {"Content-Type": "application/json"}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id

    crm_response: dict[str, Any] | None = None
    try:
        response = requests.post(
            target_crm_url,
            json=outbound_payload,
            headers=headers,
            timeout=5,
        )
        response.raise_for_status()
        crm_response = response.json()
    except Exception as exc:
        logger.warning(
            "CRM forward request failed for external_lead_id=%s: %s",
            external_lead_id,
            exc,
        )

    return {
        "lead_id": lead_id_str,
        "external_lead_id": external_lead_id,
        "forwarded": True,
        "crm_response": crm_response,
    }
