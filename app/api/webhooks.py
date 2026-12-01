import asyncio
import json
import logging

from fastapi import APIRouter, Header, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy import text

from app.db import SessionLocal, set_tenant
from app.logging_config import log_event, set_log_context
from app.schemas import LeadPayload
from app.security import dummy_verify, verify_signature
from app.services.legacy_processor import ingest_lead
from app.tasks import enqueue_qualification

logger = logging.getLogger(__name__)
router = APIRouter()


def _unauthorized() -> JSONResponse:
    return JSONResponse({"detail": "Invalid or missing signature"}, status_code=401)


@router.post("/v1/webhooks/{tenant_slug}/leads")
async def receive_lead(
    tenant_slug: str,
    request: Request,
    x_imperion_signature: str | None = Header(default=None),
    x_idempotency_key: str | None = Header(default=None),
):
    body = await request.body()  # RAW bytes: HMAC is computed before any JSON parsing
    correlation_id = getattr(request.state, "correlation_id", None)

    async with SessionLocal() as session:
        async with session.begin():  # ONE transaction / ONE connection for lookup + insert
            row = (await session.execute(
                text("SELECT id, webhook_secret FROM auth_tenant_by_slug(:s)"), {"s": tenant_slug}
            )).first()
            if row is None:
                dummy_verify(body, x_imperion_signature)
                log_event(logger, "webhook.rejected", logging.WARNING, reason="unknown_tenant_or_bad_signature")
                return _unauthorized()
            tenant_id, secret = row
            if not verify_signature(secret, body, x_imperion_signature):
                set_log_context(tenant_id=tenant_id)
                log_event(logger, "webhook.rejected", logging.WARNING, reason="unknown_tenant_or_bad_signature")
                return _unauthorized()
            set_log_context(tenant_id=tenant_id)

            try:
                data = json.loads(body)
                if not isinstance(data, dict):
                    raise ValueError("body must be a JSON object")
            except ValueError:
                return JSONResponse({"detail": "Body must be a valid JSON object"}, status_code=400)
            try:
                payload = LeadPayload.model_validate(data)
            except ValidationError as exc:
                errors = [{"loc": list(e["loc"]), "msg": e["msg"]} for e in exc.errors()]  # never echo input
                return JSONResponse({"detail": errors}, status_code=422)
            if not payload.external_lead_id:
                if not (x_idempotency_key and x_idempotency_key.strip()):
                    return JSONResponse({"detail": "external_lead_id or X-Idempotency-Key required"}, status_code=422)
                payload = payload.model_copy(update={"external_lead_id": x_idempotency_key.strip()[:255]})

            await set_tenant(session, tenant_id)
            result = await ingest_lead(
                session, tenant_id, payload, data,
                correlation_id=correlation_id, idempotency_key=x_idempotency_key,
            )
    set_log_context(lead_id=result.lead_id)

    if not result.created:
        log_event(logger, "webhook.duplicate", external_lead_id=payload.external_lead_id)
        return JSONResponse({"status": "duplicate", "lead_id": str(result.lead_id)}, status_code=200)

    # Exactly one request (the one whose INSERT won) reaches this line for a logical lead.
    try:
        await asyncio.to_thread(enqueue_qualification, tenant_id, result.lead_id, correlation_id)
    except Exception as exc:  # broker down: lead is durable in INGESTED; the sweeper re-enqueues it
        log_event(logger, "webhook.enqueue_failed", logging.ERROR, error=type(exc).__name__)
    log_event(logger, "lead.ingested", external_lead_id=payload.external_lead_id)
    return JSONResponse({"status": "accepted", "lead_id": str(result.lead_id)}, status_code=202)
