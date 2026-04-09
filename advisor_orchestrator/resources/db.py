from __future__ import annotations

from contextlib import asynccontextmanager
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from dagster import InitResourceContext

from advisor_orchestrator.config.settings import get_settings


class DatabaseResource:
    def __init__(self, engine: AsyncEngine):
        self.engine = engine
        self.session_factory = async_sessionmaker(bind=self.engine, class_=AsyncSession, expire_on_commit=False)

    @asynccontextmanager
    async def session(self):
        async with self.session_factory() as session:
            yield session


def db_resource(_: InitResourceContext) -> DatabaseResource:
    settings = get_settings()
    engine = create_async_engine(settings.database_url, future=True, pool_pre_ping=True)
    return DatabaseResource(engine)
