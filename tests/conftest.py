import asyncio
import json
from pathlib import Path

import pytest
import pytest_asyncio
from sqlalchemy import event, JSON
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.database import Base
from src.domain.models import *  # noqa: ensure models registered


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture
async def async_engine():
    """In-memory SQLite engine with JSONB -> JSON compatibility."""
    engine = create_async_engine("sqlite+aiosqlite://", echo=False)

    # SQLite doesn't have JSONB -- patch columns to use JSON at create time
    @event.listens_for(engine.sync_engine, "connect")
    def _set_sqlite_pragma(dbapi_conn, connection_record):
        cursor = dbapi_conn.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    async with engine.begin() as conn:
        # Replace JSONB with JSON for SQLite
        for table in Base.metadata.tables.values():
            for col in table.columns:
                if hasattr(col.type, '__class__') and col.type.__class__.__name__ == 'JSONB':
                    col.type = JSON()
        await conn.run_sync(Base.metadata.create_all)

    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def async_session(async_engine):
    session_factory = async_sessionmaker(
        bind=async_engine, class_=AsyncSession, expire_on_commit=False
    )
    async with session_factory() as session:
        yield session


@pytest_asyncio.fixture
async def session_factory(async_engine):
    return async_sessionmaker(
        bind=async_engine, class_=AsyncSession, expire_on_commit=False
    )


@pytest.fixture
def shopify_payload() -> bytes:
    path = Path(__file__).parent.parent / "fixtures" / "shopify_order.json"
    return path.read_bytes()


@pytest.fixture
def shopify_payload_dict() -> dict:
    path = Path(__file__).parent.parent / "fixtures" / "shopify_order.json"
    return json.loads(path.read_text())


@pytest.fixture
def shopify_fulfilled_payload() -> bytes:
    path = Path(__file__).parent.parent / "fixtures" / "shopify_order_fulfilled.json"
    return path.read_bytes()
