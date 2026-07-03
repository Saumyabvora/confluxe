"""FastAPI application entry point — wires all components together."""

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI

from src.adapters.amazon.adapter import AmazonAdapter
from src.adapters.ebay.adapter import EbayAdapter
from src.adapters.legacy_3pl.adapter import Legacy3PLAdapter
from src.adapters.legacy_3pl.poller import DirectoryPoller
from src.adapters.shopify.adapter import ShopifyAdapter
from src.adapters.shopify.client import ShopifyClient
from src.agent.service import AgentService
from src.api.agent import router as agent_router
from src.api.health import router as health_router
from src.api.orders import router as orders_router
from src.api.webhooks import router as webhook_router
from src.config import settings
from src.database import async_session_factory, engine
from src.domain.service import OrderService
from src.ingestion.engine import IngestionEngine
from src.ingestion.rate_limiter import TokenBucketRateLimiter

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL),
    format="%(asctime)s %(levelname)-8s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- STARTUP ---
    logger.info("Starting Universal Order Ingestion Service")

    # Core services
    order_service = OrderService()
    ingestion_engine = IngestionEngine(order_service, async_session_factory)
    agent_service = AgentService(order_service)

    # Adapters
    shopify_adapter = ShopifyAdapter(settings)
    amazon_adapter = AmazonAdapter()
    ebay_adapter = EbayAdapter()
    legacy_3pl_adapter = Legacy3PLAdapter()

    ingestion_engine.register_adapter(shopify_adapter)
    ingestion_engine.register_adapter(amazon_adapter)
    ingestion_engine.register_adapter(ebay_adapter)
    ingestion_engine.register_adapter(legacy_3pl_adapter)

    # Shopify API client with rate limiting
    shopify_rate_limiter = TokenBucketRateLimiter(
        rate=settings.SHOPIFY_RATE_LIMIT_RATE,
        capacity=settings.SHOPIFY_RATE_LIMIT_CAPACITY,
        adapter_name="shopify",
    )
    shopify_client = ShopifyClient(settings, shopify_rate_limiter)

    # Directory poller for Legacy 3PL
    watch_dir = Path(settings.WATCH_DIR)
    poller = DirectoryPoller(
        watch_dir=str(watch_dir),
        processed_dir=str(watch_dir.parent / "processed"),
        failed_dir=str(watch_dir.parent / "failed"),
        engine=ingestion_engine,
        session_factory=async_session_factory,
        poll_interval=settings.POLL_INTERVAL_SECONDS,
    )
    await poller.start()

    # Store in app.state for route dependency injection
    app.state.engine = ingestion_engine
    app.state.order_service = order_service
    app.state.agent_service = agent_service
    app.state.shopify_client = shopify_client

    yield

    # --- SHUTDOWN ---
    logger.info("Shutting down")
    await poller.stop()
    await shopify_client.close()
    await engine.dispose()


app = FastAPI(
    title="Universal Order Ingestion Service",
    version="0.1.0",
    description="Multi-source order ingestion with agent-ready exception tracking",
    lifespan=lifespan,
)

app.include_router(health_router)
app.include_router(webhook_router)
app.include_router(orders_router)
app.include_router(agent_router)
