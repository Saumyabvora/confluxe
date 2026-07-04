import json

import pytest

from src.adapters.ebay.adapter import EbayAdapter
from src.domain.enums import FulfillmentStatus, SourceChannel
from src.domain.schemas import UnifiedOrderCreate


@pytest.fixture
def adapter():
    return EbayAdapter()


class TestEbayAdapter:
    def test_channel_name(self, adapter):
        assert adapter.channel_name == "ebay"

    @pytest.mark.asyncio
    async def test_validate_valid_payload(self, adapter, ebay_payload):
        valid, error = await adapter.validate_payload(ebay_payload)
        assert valid is True
        assert error is None

    @pytest.mark.asyncio
    async def test_validate_with_payload_wrapper(self, adapter, ebay_payload_dict):
        raw = json.dumps({"payload": ebay_payload_dict}).encode()
        valid, error = await adapter.validate_payload(raw)
        assert valid is True
        assert error is None

    @pytest.mark.asyncio
    async def test_validate_invalid_json(self, adapter):
        valid, error = await adapter.validate_payload(b"not json")
        assert valid is False
        assert "Invalid JSON" in error

    @pytest.mark.asyncio
    async def test_validate_invalid_schema(self, adapter):
        valid, error = await adapter.validate_payload(b'{"key": "value"}')
        assert valid is False
        assert "validation failed" in error.lower() or "validation" in error.lower()

    @pytest.mark.asyncio
    async def test_transform(self, adapter, ebay_payload, ebay_payload_dict):
        result = await adapter.transform(ebay_payload)
        assert isinstance(result, UnifiedOrderCreate)
        assert result.source_channel == SourceChannel.EBAY
        assert result.external_order_id == ebay_payload_dict["orderId"]
        assert result.customer_email == "alex.rivera@example.com"
        assert len(result.line_items) == len(ebay_payload_dict["lineItems"])

    @pytest.mark.asyncio
    async def test_transform_fulfilled_line_item(self, adapter, ebay_payload_dict):
        ebay_payload_dict["lineItems"][0]["lineItemFulfillmentStatus"] = "FULFILLED"
        raw = json.dumps(ebay_payload_dict).encode()

        result = await adapter.transform(raw)

        assert result.line_items[0].fulfillment_status == FulfillmentStatus.SHIPPED

    @pytest.mark.asyncio
    async def test_acknowledge(self, adapter):
        result = await adapter.acknowledge("27-11768-12345")
        assert result is True
