from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator

Tier = Literal["HOT", "WARM", "COLD"]
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class LeadPayload(BaseModel):
    """Inbound webhook body. Validated AFTER the HMAC check."""

    external_lead_id: str | None = Field(default=None, min_length=1, max_length=255)
    name: str = Field(min_length=1, max_length=255)
    company: str = Field(default="", max_length=255)
    email: str = Field(max_length=255)
    message: str = Field(default="", max_length=10_000)
    source: dict[str, Any] = Field(default_factory=dict)

    @field_validator("external_lead_id", "name", "company", "email", "message", mode="before")
    @classmethod
    def _strip(cls, v: Any) -> Any:
        # Strict types: None / numbers are rejected instead of becoming the string "None".
        if v is None:
            return v
        if not isinstance(v, str):
            raise ValueError("must be a string")
        return v.strip()

    @field_validator("email")
    @classmethod
    def _email(cls, v: str) -> str:
        if not _EMAIL_RE.match(v):
            raise ValueError("invalid email address")
        return v


class QualificationOutput(BaseModel):
    """Strict contract for the LLM response. HTTP 200 proves nothing; this does."""

    model_config = ConfigDict(extra="ignore")

    score: StrictInt = Field(ge=0, le=100)
    tier: Tier
    intent_category: str = Field(min_length=1, max_length=100)
    reasoning: str = Field(max_length=250)


class QualificationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    score: int
    tier: str
    intent_category: str
    reasoning: str
    llm_attempts: int
    created_at: datetime


class DeliveryOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    delivery_id: UUID
    status: str
    attempts: int
    max_attempts: int
    last_error: str | None
    crm_record_id: str | None
    next_attempt_at: datetime
    dispatched_at: datetime | None


class LeadOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    external_lead_id: str
    name: str
    company: str
    email: str
    status: str
    tier: str | None
    score: int | None
    correlation_id: str | None
    created_at: datetime
    updated_at: datetime


class LeadDetail(LeadOut):
    message: str
    source: dict[str, Any]
    failure_details: dict[str, Any] | None
    qualification: QualificationOut | None = None
    delivery: DeliveryOut | None = None


class LeadPage(BaseModel):
    items: list[LeadOut]
    next_cursor: str | None
