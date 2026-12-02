import hashlib
import hmac
from unittest import mock

import pytest
from pydantic import ValidationError

from app import security
from app.schemas import LeadPayload, QualificationOutput
from app.services.legacy_processor import parse_lead_payload


def test_signature_roundtrip_and_tamper():
    body = b'{"a":1}'
    sig = security.sign("s3cret", body)
    assert sig == hmac.new(b"s3cret", body, hashlib.sha256).hexdigest()
    assert security.verify_signature("s3cret", body, sig)
    assert security.verify_signature("s3cret", body, "sha256=" + sig)
    assert not security.verify_signature("s3cret", body + b" ", sig)  # raw bytes matter (whitespace)
    assert not security.verify_signature("other", body, sig)
    assert not security.verify_signature("s3cret", body, None)
    assert not security.verify_signature("s3cret", body, "")
    assert not security.verify_signature("s3cret", body, "ünïcödé")  # non-ASCII header must not crash


def test_verification_uses_constant_time_compare():
    with mock.patch("app.security.hmac.compare_digest", wraps=hmac.compare_digest) as spy:
        security.verify_signature("k", b"x", "abc")
    assert spy.called


@pytest.mark.parametrize("payload", [
    {"score": 85, "tier": "HOT", "intent_category": "demo", "reasoning": "ok"},
    {"score": 0, "tier": "COLD", "intent_category": "x", "reasoning": ""},
    {"score": 100, "tier": "WARM", "intent_category": "x", "reasoning": "r" * 250},
])
def test_qualification_output_accepts_valid(payload):
    assert QualificationOutput.model_validate(payload).tier == payload["tier"]


@pytest.mark.parametrize("payload", [
    {"score": 101, "tier": "HOT", "intent_category": "x", "reasoning": "r"},
    {"score": -1, "tier": "HOT", "intent_category": "x", "reasoning": "r"},
    {"score": "85", "tier": "HOT", "intent_category": "x", "reasoning": "r"},   # strict int
    {"score": True, "tier": "HOT", "intent_category": "x", "reasoning": "r"},   # bool is not an int here
    {"score": 85.5, "tier": "HOT", "intent_category": "x", "reasoning": "r"},
    {"score": 50, "tier": "LUKEWARM", "intent_category": "x", "reasoning": "r"},
    {"score": 50, "tier": "hot", "intent_category": "x", "reasoning": "r"},
    {"score": 50, "tier": "HOT", "intent_category": "", "reasoning": "r"},
    {"score": 50, "tier": "HOT", "intent_category": "x", "reasoning": "r" * 251},
    {"score": 50, "tier": "HOT", "intent_category": "x"},
])
def test_qualification_output_rejects_invalid(payload):
    with pytest.raises(ValidationError):
        QualificationOutput.model_validate(payload)


def test_lead_payload_is_strict_about_types_and_strips():
    assert LeadPayload(name="  Ann ", email=" a@b.co ").name == "Ann"
    with pytest.raises(ValidationError):
        LeadPayload(name=None, email="a@b.co")
    with pytest.raises(ValidationError):
        LeadPayload(name="n", email="nope")


def test_parse_lead_payload_falls_back_to_idempotency_key():
    p = parse_lead_payload({"name": "n", "email": "a@b.co"}, idempotency_key="evt-9")
    assert p.external_lead_id == "evt-9"
    with pytest.raises(ValueError):
        parse_lead_payload({"name": "n", "email": "a@b.co"})
