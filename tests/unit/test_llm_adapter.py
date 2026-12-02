"""LLM adapter with a SYNTHETIC transport (httpx.MockTransport). These prove the adapter's own
branching logic only - not provider behaviour. Real-mock-container coverage is in tests/integration."""
import json

import httpx
import pytest

from app.config import settings
from app.services import llm

LEAD = {"lead_id": "L", "name": "n", "company": "c", "email": "e@e.ee", "message": "m", "source": {}}
GOOD = {"score": 55, "tier": "WARM", "intent_category": "eval", "reasoning": "fine"}


def client_for(*responses):
    it = iter(responses)
    calls = []

    def handler(request):
        calls.append(json.loads(request.content))
        r = next(it)
        if isinstance(r, Exception):
            raise r
        return r
    return httpx.AsyncClient(transport=httpx.MockTransport(handler)), calls


async def test_valid_response_one_call():
    c, calls = client_for(httpx.Response(200, json=GOOD))
    out, n = await llm.qualify(LEAD, c)
    assert (out.tier, n, len(calls)) == ("WARM", 1, 1)


async def test_malformed_then_valid_is_corrected_and_hint_is_sent():
    c, calls = client_for(httpx.Response(200, text='{"score": 8'), httpx.Response(200, json=GOOD))
    out, n = await llm.qualify(LEAD, c)
    assert n == 2 and "correction_hint" in calls[1] and "correction_hint" not in calls[0]


async def test_self_correction_is_bounded():
    bad = httpx.Response(200, json={**GOOD, "score": 999})
    c, calls = client_for(bad, bad, bad, bad, bad)
    with pytest.raises(llm.LLMOutputInvalid) as e:
        await llm.qualify(LEAD, c)
    assert len(calls) == 1 + settings.LLM_MAX_VALIDATION_RETRIES == 3
    assert e.value.details["attempts"] == 3 and e.value.details["last_error"].startswith("schema_violation")


async def test_non_object_json_is_rejected_not_crashed():
    c, _ = client_for(*[httpx.Response(200, text="[1,2,3]")] * 3)
    with pytest.raises(llm.LLMOutputInvalid):
        await llm.qualify(LEAD, c)


@pytest.mark.parametrize("status", [429, 502, 503, 504])
async def test_transient_statuses(status):
    c, calls = client_for(httpx.Response(status))
    with pytest.raises(llm.TransientLLMError):
        await llm.qualify(LEAD, c)
    assert len(calls) == 1  # no in-process hammering; Celery owns backoff


@pytest.mark.parametrize("exc", [httpx.ReadTimeout("t"), httpx.ConnectError("c")])
async def test_network_errors_are_transient(exc):
    c, _ = client_for(exc)
    with pytest.raises(llm.TransientLLMError):
        await llm.qualify(LEAD, c)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 422])
async def test_other_4xx_are_permanent(status):
    c, _ = client_for(httpx.Response(status))
    with pytest.raises(llm.PermanentLLMError):
        await llm.qualify(LEAD, c)


async def test_openai_provider_requires_key_and_parses_chat_envelope(monkeypatch):
    monkeypatch.setattr(settings, "LLM_PROVIDER", "openai")
    monkeypatch.setattr(settings, "OPENAI_API_KEY", None)
    c, _ = client_for(httpx.Response(200, json={}))
    with pytest.raises(llm.PermanentLLMError):
        await llm.qualify(LEAD, c)
    monkeypatch.setattr(settings, "OPENAI_API_KEY", "test-key-not-real")
    env = {"choices": [{"message": {"content": json.dumps(GOOD)}}]}
    c, calls = client_for(httpx.Response(200, json=env))
    out, _ = await llm.qualify(LEAD, c)
    assert out.score == 55
