from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="Imperion Mock External Services", version="0.1.0")

_llm_request_counter = 0
_llm_calls_by_lead: dict[str, int] = {}
_crm_delivery_attempts: dict[str, int] = {}
_crm_created: dict[str, int] = {}  # records actually created per delivery id
_crm_correlation: dict[str, str] = {}
_crm_always_503_calls = 0
_crm_total_attempts = 0
_crm_duplicate_conflicts = 0


class QualifyRequest(BaseModel):
    lead_id: str | int
    name: str
    company: str
    email: str
    message: str


@app.post("/mock-llm/qualify")
async def mock_llm_qualify(payload: QualifyRequest) -> Response:
    global _llm_request_counter
    _llm_request_counter += 1
    lead_key = str(payload.lead_id)
    _llm_calls_by_lead[lead_key] = _llm_calls_by_lead.get(lead_key, 0) + 1
    calls_for_lead = _llm_calls_by_lead[lead_key]

    # --- Added test triggers (starter behaviour above/below is unchanged) ---
    if "TRIGGER_TRANSIENT_ALWAYS" in payload.message:
        return JSONResponse(status_code=503, content={"error": "unavailable"})
    if "TRIGGER_TRANSIENT_ONCE" in payload.message and calls_for_lead == 1:
        return JSONResponse(status_code=429, content={"error": "rate_limited"})
    if "TRIGGER_BAD_SCHEMA" in payload.message:
        return JSONResponse(status_code=200, content={"score": 150, "tier": "SUPER", "intent_category": "x", "reasoning": "y"})
    if "TRIGGER_WARM" in payload.message:
        return JSONResponse(content={"score": 55, "tier": "WARM", "intent_category": "evaluating", "reasoning": "Comparing vendors, no timeline."})
    if "TRIGGER_COLD" in payload.message:
        return JSONResponse(content={"score": 12, "tier": "COLD", "intent_category": "low_intent", "reasoning": "Generic enquiry, no buying signal."})

    if _llm_request_counter % 7 == 0 or "TRIGGER_MALFORMED_JSON" in payload.message:
        return Response(
            content='{"score": 82, "tier": "HOT", "intent_category": "enterprise',
            media_type="application/json",
            status_code=200,
        )

    return JSONResponse(
        status_code=200,
        content={
            "score": 85,
            "tier": "HOT",
            "intent_category": "high_intent_demo",
            "reasoning": "Decision maker requesting immediate pricing and onboarding.",
        },
    )


@app.post("/mock-crm/leads")
async def mock_crm_leads(
    payload: dict[str, Any],
    x_delivery_id: str | None = Header(default=None, alias="X-Delivery-ID"),
    x_correlation_id: str | None = Header(default=None, alias="X-Correlation-ID"),
) -> JSONResponse:
    global _crm_total_attempts, _crm_duplicate_conflicts

    if not x_delivery_id:
        raise HTTPException(status_code=400, detail="X-Delivery-ID header is required")

    _crm_total_attempts += 1
    if x_correlation_id:
        _crm_correlation[x_delivery_id] = x_correlation_id
    attempt = _crm_delivery_attempts.get(x_delivery_id, 0) + 1
    _crm_delivery_attempts[x_delivery_id] = attempt

    if attempt <= 2:
        return JSONResponse(
            status_code=503,
            content={
                "error": "service_unavailable",
                "attempt": attempt,
                "delivery_id": x_delivery_id,
            },
        )

    if attempt == 3:
        _crm_created[x_delivery_id] = _crm_created.get(x_delivery_id, 0) + 1
        return JSONResponse(
            status_code=200,
            content={
                "status": "synced",
                "crm_record_id": f"crm_{uuid4().hex[:12]}",
            },
        )

    _crm_duplicate_conflicts += 1
    return JSONResponse(
        status_code=409,
        content={"error": "duplicate_delivery_detected"},
    )


@app.get("/mock-crm/stats")
async def mock_crm_stats() -> dict[str, int]:
    return {
        "total_attempts": _crm_total_attempts,
        "duplicate_conflicts": _crm_duplicate_conflicts,
    }


# ---------------- Added for the assessment's integration tests ----------------
@app.get("/mock-llm/stats")
async def mock_llm_stats() -> dict[str, Any]:
    return {"total": _llm_request_counter, "by_lead": _llm_calls_by_lead}


@app.get("/mock-crm/deliveries/{delivery_id}")
async def mock_crm_delivery(delivery_id: str) -> dict[str, Any]:
    return {
        "attempts": _crm_delivery_attempts.get(delivery_id, 0),
        "created": _crm_created.get(delivery_id, 0),
        "correlation_id": _crm_correlation.get(delivery_id),
    }


@app.post("/mock-crm/always-503")
async def mock_crm_always_503() -> JSONResponse:
    """CRM outage simulator: never recovers."""
    global _crm_always_503_calls
    _crm_always_503_calls += 1
    return JSONResponse(status_code=503, content={"error": "outage"})


@app.post("/mock-crm/reject")
async def mock_crm_reject() -> JSONResponse:
    """Permanent client error (non-retryable)."""
    return JSONResponse(status_code=422, content={"error": "rejected"})
