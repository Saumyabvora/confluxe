"""Seed script -- populates the database with demo data for reviewers.

Usage:
    python scripts/seed_sample_data.py
    docker-compose exec app python scripts/seed_sample_data.py
"""

import asyncio
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Ensure project root is on sys.path so ``src`` imports resolve.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.adapters.shopify.adapter import ShopifyAdapter
from src.config import Settings
from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    FulfillmentStatus,
    OrderStatus,
    Severity,
    SourceChannel,
)
from src.domain.models import OrderEvent, OrderLineItem, UnifiedOrder
from src.database import Base
from src.domain.service import OrderService
from src.ingestion.engine import IngestionEngine

FIXTURE_PATH = PROJECT_ROOT / "fixtures" / "shopify_order.json"


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


async def _create_tables(engine) -> None:
    """Create all tables (idempotent -- uses CREATE IF NOT EXISTS)."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


# ---------------------------------------------------------------------------
# 1. Ingest the Shopify fixture through the full engine pipeline
# ---------------------------------------------------------------------------

async def ingest_shopify_fixture(
    session_factory: async_sessionmaker,
    settings: Settings,
) -> UnifiedOrder:
    order_service = OrderService()
    engine = IngestionEngine(order_service=order_service, session_factory=session_factory)

    adapter = ShopifyAdapter(settings)
    engine.register_adapter(adapter)

    raw_payload = FIXTURE_PATH.read_bytes()

    async with session_factory() as session:
        order = await engine.ingest(
            session=session,
            source_channel="shopify",
            raw_payload=raw_payload,
            content_type="application/json",
        )
    return order


# ---------------------------------------------------------------------------
# 2. Create a fulfilled Shopify order manually
# ---------------------------------------------------------------------------

async def create_fulfilled_order(session: AsyncSession) -> UnifiedOrder:
    order_id = uuid.uuid4()
    now = _utcnow()

    order = UnifiedOrder(
        id=order_id,
        external_order_id="SH-2048",
        source_channel=SourceChannel.SHOPIFY,
        status=OrderStatus.FULFILLED,
        customer_email="rohan.mehta@outlook.com",
        customer_name="Rohan Mehta",
        shipping_address={
            "address1": "15 MG Road",
            "city": "Mumbai",
            "province": "Maharashtra",
            "country": "India",
            "zip": "400001",
        },
        billing_address={
            "address1": "15 MG Road",
            "city": "Mumbai",
            "province": "Maharashtra",
            "country": "India",
            "zip": "400001",
        },
        currency="INR",
        total_amount=3498.00,
        subtotal_amount=2998.00,
        tax_amount=224.85,
        shipping_amount=275.15,
        discount_amount=0,
        placed_at=datetime(2026, 3, 28, 10, 15, 0, tzinfo=timezone.utc),
        metadata_={
            "shopify_order_name": "#SH-2048",
            "gateway": "razorpay",
            "tags": "fulfilled,repeat-customer",
        },
    )

    order.line_items = [
        OrderLineItem(
            id=uuid.uuid4(),
            order_id=order_id,
            external_line_item_id="LI-90001",
            sku="MW-SHAMPOO-250",
            product_name="Anti Hair Fall Shampoo 250ml",
            quantity=2,
            unit_price=749.00,
            total_price=1498.00,
            variant_info={"size": "250ml"},
            fulfillment_status=FulfillmentStatus.DELIVERED,
        ),
        OrderLineItem(
            id=uuid.uuid4(),
            order_id=order_id,
            external_line_item_id="LI-90002",
            sku="MW-SERUM-30",
            product_name="Hair Growth Serum 30ml",
            quantity=1,
            unit_price=1500.00,
            total_price=1500.00,
            variant_info={"size": "30ml"},
            fulfillment_status=FulfillmentStatus.DELIVERED,
        ),
    ]

    order.events = [
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order_id,
            event_type=EventType.INGESTION_COMPLETED,
            source=EventSource.SHOPIFY_WEBHOOK,
            severity=Severity.INFO,
            title="Order SH-2048 ingested successfully",
            detail="Full pipeline completed.",
            metadata_={
                "correlation_id": str(uuid.uuid4()),
                "adapter_name": "shopify",
            },
            created_at=now,
        ),
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order_id,
            event_type=EventType.FULFILLMENT_UPDATE,
            source=EventSource.SHOPIFY_WEBHOOK,
            severity=Severity.INFO,
            title="Order SH-2048 marked as delivered",
            detail="All items delivered via BlueDart tracking BD123456789.",
            metadata_={
                "carrier": "BlueDart",
                "tracking_number": "BD123456789",
            },
            created_at=now,
        ),
    ]

    session.add(order)
    await session.flush()
    return order


# ---------------------------------------------------------------------------
# 3. Create a failed Amazon order (REQUIRES_REVIEW)
# ---------------------------------------------------------------------------

async def create_amazon_failed_order(session: AsyncSession) -> UnifiedOrder:
    order_id = uuid.uuid4()
    now = _utcnow()

    order = UnifiedOrder(
        id=order_id,
        external_order_id="AMZ-114-7890456-1234567",
        source_channel=SourceChannel.AMAZON,
        status=OrderStatus.REQUIRES_REVIEW,
        customer_email="anita.desai@yahoo.in",
        customer_name="Anita Desai",
        shipping_address={
            "address1": "88 Sarjapur Road",
            "city": "Bengaluru",
            "province": "Karnataka",
            "country": "India",
            "zip": "560034",
        },
        billing_address={
            "address1": "88 Sarjapur Road",
            "city": "Bengaluru",
            "province": "Karnataka",
            "country": "India",
            "zip": "560034",
        },
        currency="INR",
        total_amount=1299.00,
        subtotal_amount=1099.00,
        tax_amount=82.43,
        shipping_amount=117.57,
        discount_amount=0,
        placed_at=datetime(2026, 4, 2, 8, 45, 0, tzinfo=timezone.utc),
        metadata_={
            "amazon_order_id": "114-7890456-1234567",
            "marketplace": "amazon.in",
            "requires_review_reason": "transformation_error",
        },
    )

    order.line_items = [
        OrderLineItem(
            id=uuid.uuid4(),
            order_id=order_id,
            external_line_item_id="AMZLI-001",
            sku="MW-BEARD-OIL-50",
            product_name="Beard Growth Oil 50ml",
            quantity=1,
            unit_price=1099.00,
            total_price=1099.00,
            variant_info={"size": "50ml"},
            fulfillment_status=FulfillmentStatus.PENDING,
        ),
    ]

    order.events = [
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order_id,
            event_type=EventType.INGESTION_STARTED,
            source=EventSource.AMAZON_WEBHOOK,
            severity=Severity.INFO,
            title="Ingestion started from amazon",
            detail="",
            metadata_={
                "correlation_id": str(uuid.uuid4()),
                "adapter_name": "amazon",
            },
            created_at=now,
        ),
        OrderEvent(
            id=uuid.uuid4(),
            order_id=order_id,
            event_type=EventType.TRANSFORMATION_FAILED,
            source=EventSource.AMAZON_WEBHOOK,
            severity=Severity.ERROR,
            title="Amazon payload transformation failed",
            detail="Missing required field 'fulfillment_channel' in Amazon payload.",
            exception_type=ExceptionType.TRANSFORMATION_ERROR,
            metadata_={
                "correlation_id": str(uuid.uuid4()),
                "adapter_name": "amazon",
                "retry_count": 0,
                "suggested_action": "Check Amazon payload schema version and retry.",
            },
            created_at=now,
        ),
    ]

    session.add(order)
    await session.flush()
    return order


# ---------------------------------------------------------------------------
# 4. Create intentional exception events
# ---------------------------------------------------------------------------

async def create_exception_events(
    session: AsyncSession,
    fulfilled_order_id: uuid.UUID,
    amazon_order_id: uuid.UUID,
) -> list[OrderEvent]:
    now = _utcnow()
    events: list[OrderEvent] = []

    # 4a. DATA_DISCREPANCY on the fulfilled order
    evt_discrepancy = OrderEvent(
        id=uuid.uuid4(),
        order_id=fulfilled_order_id,
        event_type=EventType.DATA_DISCREPANCY_DETECTED,
        source=EventSource.SYSTEM,
        severity=Severity.ERROR,
        title="Price mismatch between Shopify and warehouse",
        detail=(
            "Line item MW-SHAMPOO-250: Shopify reports unit_price=749.00 "
            "but warehouse manifest shows 699.00. Delta: 50.00 INR."
        ),
        exception_type=ExceptionType.DATA_DISCREPANCY,
        resolved=False,
        raw_data={
            "shopify_unit_price": "749.00",
            "warehouse_unit_price": "699.00",
            "sku": "MW-SHAMPOO-250",
        },
        metadata_={
            "correlation_id": str(uuid.uuid4()),
            "adapter_name": "shopify",
            "suggested_action": "Verify correct price with merchandising team.",
        },
        created_at=now,
    )
    session.add(evt_discrepancy)
    events.append(evt_discrepancy)

    # 4b. RATE_LIMIT_HIT (WARNING, unresolved) -- not linked to a specific order
    evt_rate_limit = OrderEvent(
        id=uuid.uuid4(),
        order_id=None,
        event_type=EventType.RATE_LIMIT_HIT,
        source=EventSource.SHOPIFY_WEBHOOK,
        severity=Severity.WARNING,
        title="Shopify API rate limit reached",
        detail=(
            "Received HTTP 429 from Shopify REST Admin API. "
            "Bucket: 2/40. Retry-After: 2.0s."
        ),
        exception_type=ExceptionType.RATE_LIMIT_HIT,
        resolved=False,
        raw_data={
            "http_status": 429,
            "retry_after_seconds": 2.0,
            "bucket_level": "2/40",
            "endpoint": "/admin/api/2024-01/orders.json",
        },
        metadata_={
            "correlation_id": str(uuid.uuid4()),
            "adapter_name": "shopify",
            "retry_count": 1,
            "suggested_action": "Wait for bucket to refill; auto-retry scheduled.",
        },
        created_at=now,
    )
    session.add(evt_rate_limit)
    events.append(evt_rate_limit)

    # 4c. TRANSFORMATION_ERROR on the Amazon order
    evt_transform = OrderEvent(
        id=uuid.uuid4(),
        order_id=amazon_order_id,
        event_type=EventType.EXCEPTION_RAISED,
        source=EventSource.AMAZON_WEBHOOK,
        severity=Severity.ERROR,
        title="Transformation error on Amazon order AMZ-114-7890456-1234567",
        detail=(
            "KeyError: 'fulfillment_channel'. The Amazon adapter expected "
            "field 'fulfillment_channel' but the payload uses 'fulfillment_type'. "
            "Schema version mismatch suspected."
        ),
        exception_type=ExceptionType.TRANSFORMATION_ERROR,
        resolved=False,
        raw_data={
            "missing_field": "fulfillment_channel",
            "actual_field": "fulfillment_type",
            "amazon_schema_version": "2025-11-01",
        },
        metadata_={
            "correlation_id": str(uuid.uuid4()),
            "adapter_name": "amazon",
            "retry_count": 0,
            "suggested_action": "Update Amazon adapter to handle schema v2025-11-01.",
        },
        created_at=now,
    )
    session.add(evt_transform)
    events.append(evt_transform)

    await session.flush()
    return events


# ---------------------------------------------------------------------------
# 5. Main entry point
# ---------------------------------------------------------------------------

async def main() -> None:
    settings = Settings()

    db_engine = create_async_engine(
        settings.DATABASE_URL,
        echo=False,
        pool_size=5,
        max_overflow=10,
        pool_pre_ping=True,
    )
    session_factory = async_sessionmaker(
        bind=db_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    # Ensure tables exist
    await _create_tables(db_engine)

    print("=" * 60)
    print("  Universal Order Ingestion -- Seed Script")
    print("=" * 60)
    print()

    # --- Step 1: Ingest Shopify fixture via engine ---
    print("[1/4] Ingesting Shopify fixture through the full pipeline ...")
    shopify_order = await ingest_shopify_fixture(session_factory, settings)
    print(f"      Created order: {shopify_order.external_order_id}  (id={shopify_order.id})")
    print(f"      Status: {shopify_order.status.value}  |  Channel: {shopify_order.source_channel.value}")
    print(f"      Line items: {len(shopify_order.line_items)}")
    print()

    # --- Step 2 & 3: Manual orders ---
    async with session_factory() as session:
        print("[2/4] Creating fulfilled Shopify order (manual) ...")
        fulfilled_order = await create_fulfilled_order(session)
        print(f"      Created order: {fulfilled_order.external_order_id}  (id={fulfilled_order.id})")
        print(f"      Status: {fulfilled_order.status.value}  |  Channel: {fulfilled_order.source_channel.value}")
        print(f"      Line items: {len(fulfilled_order.line_items)}")
        print()

        print("[3/4] Creating Amazon failed order (REQUIRES_REVIEW, manual) ...")
        amazon_order = await create_amazon_failed_order(session)
        print(f"      Created order: {amazon_order.external_order_id}  (id={amazon_order.id})")
        print(f"      Status: {amazon_order.status.value}  |  Channel: {amazon_order.source_channel.value}")
        print(f"      Line items: {len(amazon_order.line_items)}")
        print()

        # --- Step 4: Exception events ---
        print("[4/4] Creating exception events ...")
        exceptions = await create_exception_events(
            session,
            fulfilled_order_id=fulfilled_order.id,
            amazon_order_id=amazon_order.id,
        )
        for evt in exceptions:
            print(f"      Exception: {evt.exception_type.value:<25} severity={evt.severity.value:<8} order={'(none)' if evt.order_id is None else str(evt.order_id)[:8] + '...'}")
        print()

        await session.commit()

    # --- Summary ---
    print("=" * 60)
    print("  Seed complete!")
    print("=" * 60)
    print()
    print("  Orders created:")
    print(f"    1. {shopify_order.external_order_id:<30} [{shopify_order.source_channel.value}]  status={shopify_order.status.value}")
    print(f"    2. {fulfilled_order.external_order_id:<30} [{fulfilled_order.source_channel.value}]  status={fulfilled_order.status.value}")
    print(f"    3. {amazon_order.external_order_id:<30} [{amazon_order.source_channel.value}]  status={amazon_order.status.value}")
    print()
    print("  Exception events created:")
    print(f"    - DATA_DISCREPANCY        (ERROR)    on order {fulfilled_order.external_order_id}")
    print(f"    - RATE_LIMIT_HIT          (WARNING)  unlinked (system-wide)")
    print(f"    - TRANSFORMATION_ERROR    (ERROR)    on order {amazon_order.external_order_id}")
    print()

    await db_engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
