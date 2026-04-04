from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import ValidationError

from src.domain.enums import (
    EventSource,
    EventType,
    FulfillmentStatus,
    ProcessingStatus,
    Severity,
    SourceChannel,
)
from src.domain.schemas import (
    OrderEventCreate,
    OrderLineItemCreate,
    RawIngestCreate,
    UnifiedOrderCreate,
    UnifiedOrderRead,
)


class TestUnifiedOrderCreate:
    def test_valid(self):
        order = UnifiedOrderCreate(
            external_order_id="ORD-1",
            source_channel=SourceChannel.SHOPIFY,
            currency="INR",
            total_amount=Decimal("1000"),
            subtotal_amount=Decimal("900"),
            tax_amount=Decimal("100"),
            shipping_amount=Decimal("0"),
            placed_at=datetime.now(timezone.utc),
            line_items=[
                OrderLineItemCreate(
                    external_line_item_id="LI-1",
                    sku="SKU",
                    product_name="Prod",
                    quantity=1,
                    unit_price=Decimal("900"),
                    total_price=Decimal("900"),
                )
            ],
        )
        assert order.external_order_id == "ORD-1"
        assert order.discount_amount == Decimal("0")

    def test_missing_required_field(self):
        with pytest.raises(ValidationError):
            UnifiedOrderCreate(
                external_order_id="ORD-1",
                # missing source_channel and other required fields
                currency="INR",
                line_items=[],
            )

    def test_defaults(self):
        order = UnifiedOrderCreate(
            external_order_id="ORD-2",
            source_channel=SourceChannel.AMAZON,
            currency="INR",
            total_amount=Decimal("500"),
            subtotal_amount=Decimal("500"),
            tax_amount=Decimal("0"),
            shipping_amount=Decimal("0"),
            placed_at=datetime.now(timezone.utc),
            line_items=[],
        )
        assert order.discount_amount == Decimal("0")
        assert order.metadata == {}
        assert order.customer_email is None


class TestOrderLineItemCreate:
    def test_valid(self):
        item = OrderLineItemCreate(
            external_line_item_id="LI-1",
            sku="SKU-001",
            product_name="Test",
            quantity=3,
            unit_price=Decimal("100"),
            total_price=Decimal("300"),
        )
        assert item.fulfillment_status == FulfillmentStatus.PENDING
        assert item.variant_info == {}


class TestOrderEventCreate:
    def test_optional_order_id(self):
        event = OrderEventCreate(
            event_type=EventType.INGESTION_STARTED,
            source=EventSource.SYSTEM,
            title="Test",
        )
        assert event.order_id is None
        assert event.severity == Severity.INFO

    def test_with_order_id(self):
        oid = uuid4()
        event = OrderEventCreate(
            order_id=oid,
            event_type=EventType.STATUS_CHANGED,
            source=EventSource.SYSTEM,
            title="Changed",
        )
        assert event.order_id == oid


class TestRawIngestCreate:
    def test_valid(self):
        raw = RawIngestCreate(
            source_channel=SourceChannel.SHOPIFY,
            raw_payload='{"a": 1}',
            content_type="application/json",
            checksum="sha256hash",
        )
        assert raw.order_id is None
        assert raw.checksum == "sha256hash"
