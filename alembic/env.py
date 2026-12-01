import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings

config = context.config
if config.config_file_name:
    fileConfig(config.config_file_name)

# Migrations run as the schema OWNER (DATABASE_ADMIN_URL), never as the runtime role.
target_metadata = None


def _run(connection):
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def _main():
    engine = create_async_engine(settings.DATABASE_ADMIN_URL, poolclass=NullPool)
    async with engine.connect() as conn:
        await conn.run_sync(_run)
    await engine.dispose()


asyncio.run(_main())
