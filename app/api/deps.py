from uuid import UUID

from fastapi import Header, HTTPException
from sqlalchemy import text

from app.db import system_txn
from app.logging_config import set_log_context
from app.security import hash_api_key


async def current_tenant_id(x_api_key: str | None = Header(default=None)) -> UUID:
    """Mandatory dependency for every tenant-scoped route: API key -> tenant id.
    Handlers then open `tenant_txn(tenant_id)`, which makes PostgreSQL enforce isolation too."""
    if not x_api_key:
        raise HTTPException(status_code=401, detail="Missing API key")
    async with system_txn() as s:
        tenant_id = (await s.execute(
            text("SELECT id FROM auth_tenant_by_api_key(:h)"), {"h": hash_api_key(x_api_key)}
        )).scalar_one_or_none()
    if tenant_id is None:
        raise HTTPException(status_code=401, detail="Invalid API key")
    set_log_context(tenant_id=tenant_id)
    return tenant_id
