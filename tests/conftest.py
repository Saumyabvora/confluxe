import asyncio
import json
from pathlib import Path

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event, JSON
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.database import Base, get_session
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


# ---------------------------------------------------------------------------
# Payload fixtures
# ---------------------------------------------------------------------------

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"


@pytest.fixture
def shopify_payload() -> bytes:
    return (FIXTURES_DIR / "shopify_order.json").read_bytes()


@pytest.fixture
def shopify_payload_dict() -> dict:
    return json.loads((FIXTURES_DIR / "shopify_order.json").read_text())


@pytest.fixture
def shopify_fulfilled_payload() -> bytes:
    return (FIXTURES_DIR / "shopify_order_fulfilled.json").read_bytes()


@pytest.fixture
def amazon_payload() -> bytes:
    return (FIXTURES_DIR / "amazon_order.json").read_bytes()


@pytest.fixture
def amazon_payload_dict() -> dict:
    return json.loads((FIXTURES_DIR / "amazon_order.json").read_text())


@pytest.fixture
def ebay_payload() -> bytes:
    return (FIXTURES_DIR / "ebay_order.json").read_bytes()


@pytest.fixture
def ebay_payload_dict() -> dict:
    return json.loads((FIXTURES_DIR / "ebay_order.json").read_text())


@pytest.fixture
def legacy_3pl_payload() -> bytes:
    return (FIXTURES_DIR / "legacy_3pl_order.xml").read_bytes()


# ---------------------------------------------------------------------------
# Test FastAPI app + async HTTP client for E2E API tests
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def test_app(async_engine, session_factory):
    """A FastAPI app wired to in-memory SQLite with all services attached."""
    from src.adapters.ebay.adapter import EbayAdapter
    from src.adapters.shopify.adapter import ShopifyAdapter
    from src.agent.service import AgentService
    from src.api.agent import router as agent_router
    from src.api.health import router as health_router
    from src.api.orders import router as orders_router
    from src.api.webhooks import router as webhook_router
    from src.config import Settings
    from src.domain.service import OrderService
    from src.ingestion.engine import IngestionEngine

    app = FastAPI()

    # Wire services
    order_service = OrderService()
    engine = IngestionEngine(order_service, session_factory)
    agent_service = AgentService(order_service)

    settings = Settings(SHOPIFY_WEBHOOK_SECRET="")
    shopify_adapter = ShopifyAdapter(settings)
    ebay_adapter = EbayAdapter()
    engine.register_adapter(shopify_adapter)
    engine.register_adapter(ebay_adapter)

    app.state.engine = engine
    app.state.order_service = order_service
    app.state.agent_service = agent_service

    # Override DB session dependency
    async def _override_session():
        async with session_factory() as session:
            try:
                yield session
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_session] = _override_session

    app.include_router(health_router)
    app.include_router(webhook_router)
    app.include_router(orders_router)
    app.include_router(agent_router)

    return app


@pytest_asyncio.fixture
async def client(test_app):
    """Async HTTP client for E2E API testing."""
    transport = ASGITransport(app=test_app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
