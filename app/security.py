import hashlib
import hmac

_DUMMY_SECRET = "x" * 32  # compared against when the tenant is unknown (uniform work)


def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify_signature(secret: str, body: bytes, header: str | None) -> bool:
    """HMAC-SHA256 over the RAW body bytes, constant-time compare. Accepts 'sha256=<hex>'."""
    if not header:
        return False
    provided = header.strip()
    if provided.lower().startswith("sha256="):
        provided = provided[7:]
    expected = sign(secret, body)
    return hmac.compare_digest(expected.encode(), provided.encode("utf-8", "ignore"))


def dummy_verify(body: bytes, header: str | None) -> bool:
    verify_signature(_DUMMY_SECRET, body, header)
    return False


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()
