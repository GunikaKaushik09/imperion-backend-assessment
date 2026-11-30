from typing import Any
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="Imperion Mock External Services", version="0.1.0")

_llm_request_counter = 0
_crm_delivery_attempts: dict[str, int] = {}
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
) -> JSONResponse:
    global _crm_total_attempts, _crm_duplicate_conflicts

    if not x_delivery_id:
        raise HTTPException(status_code=400, detail="X-Delivery-ID header is required")

    _crm_total_attempts += 1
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
