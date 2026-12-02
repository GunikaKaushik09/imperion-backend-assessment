"""Database access. Every tenant-scoped unit of work goes through `tenant_txn`."""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncIterator
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings


def make_engine(url: str, *, null_pool: bool = False, **kw: Any):
    if null_pool:
        return create_async_engine(url, poolclass=NullPool)
    opts = {"pool_pre_ping": True, "pool_size": 10, "max_overflow": 20, **kw}
    return create_async_engine(url, **opts)


engine = make_engine(settings.DATABASE_URL, null_pool=settings.DB_NULL_POOL)
SessionLocal = async_sessionmaker(engine, expire_on_commit=False)


def as_uuid(value: Any) -> UUID:
    return value if isinstance(value, UUID) else UUID(str(value))


async def set_tenant(session: AsyncSession, tenant_id: Any) -> None:
    """SET LOCAL app.current_tenant_id for the *current transaction only*.

    SET LOCAL cannot take bind parameters; the value is a `uuid.UUID` rendered by
    Python, so it cannot carry SQL. Transaction-scoped => it is discarded at
    COMMIT/ROLLBACK and can never leak to the next user of a pooled connection.
    """
    tid = as_uuid(tenant_id)
    await session.execute(text(f"SET LOCAL app.current_tenant_id = '{tid}'"))


@asynccontextmanager
async def tenant_txn(tenant_id: Any, factory: async_sessionmaker | None = None) -> AsyncIterator[AsyncSession]:
    """One transaction with tenant context set. Commits on success, rolls back on error."""
    async with (factory or SessionLocal)() as session:
        async with session.begin():
            await set_tenant(session, tenant_id)
            yield session


@asynccontextmanager
async def system_txn(factory: async_sessionmaker | None = None) -> AsyncIterator[AsyncSession]:
    """Transaction WITHOUT tenant context. Under RLS it sees no tenant rows; it may only
    call the SECURITY DEFINER lookup functions (auth_*, find_stale_work)."""
    async with (factory or SessionLocal)() as session:
        async with session.begin():
            yield session
