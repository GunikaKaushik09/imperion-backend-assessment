import json
import logging

import pytest

from app.config import settings
from app.logging_config import JsonFormatter, clear_log_context, log_event, set_log_context
from app.services.outbox import backoff_delay, delivery_id_for, validate_crm_url
import uuid


def test_backoff_is_exponential_capped_and_jittered():
    for attempt in range(1, 10):
        ceiling = min(60, 1.0 * 2 ** (attempt - 1))
        samples = [backoff_delay(attempt, 1.0, 60) for _ in range(200)]
        assert all(ceiling / 2 <= s <= ceiling for s in samples)
    assert len({round(backoff_delay(5, 1.0, 60), 6) for _ in range(50)}) > 1  # actually jittered


def test_delivery_id_is_deterministic_and_unique_per_lead():
    t, l1, l2 = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    assert delivery_id_for(t, l1) == delivery_id_for(t, l1) != delivery_id_for(t, l2)


@pytest.mark.parametrize("url", ["ftp://x/y", "file:///etc/passwd", "javascript:alert(1)", "http://", "not a url"])
def test_crm_url_scheme_validation(url):
    with pytest.raises(ValueError):
        validate_crm_url(url)


def test_crm_allowlist(monkeypatch):
    monkeypatch.setattr(settings, "CRM_ALLOWED_HOSTS", "crm.client.test")
    validate_crm_url("https://crm.client.test/hook")
    with pytest.raises(ValueError):
        validate_crm_url("http://169.254.169.254/latest/meta-data")


def test_json_formatter_fields_and_redaction():
    rec = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", None, None)
    rec.event, rec.fields = "thing.happened", {"email": "a@b.co", "signature": "zzz", "attempt": 2, "payload": {"a": 1}}
    clear_log_context()
    set_log_context(correlation_id="c1", tenant_id="t1", lead_id="l1")
    doc = json.loads(JsonFormatter().format(rec))
    clear_log_context()
    assert doc["event"] == "thing.happened" and doc["correlation_id"] == "c1" and doc["tenant_id"] == "t1" and doc["lead_id"] == "l1"
    assert doc["attempt"] == 2 and "timestamp" in doc and doc["level"] == "INFO"
    assert not {"email", "signature", "payload"} & doc.keys()
