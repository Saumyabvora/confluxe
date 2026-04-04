import json
from decimal import Decimal

import pytest

from src.adapters.shopify.schemas import ShopifyOrder
from src.adapters.shopify.transformer import transform_shopify_order
from src.domain.enums import FulfillmentStatus, SourceChannel
from src.domain.exceptions import TransformationError


class TestShopifyTransformer:
    def test_basic_transformation(self, shopify_payload_dict):
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        assert result.external_order_id == str(shopify_payload_dict["id"])
        assert result.source_channel == SourceChannel.SHOPIFY
        assert result.currency == "INR"
        assert result.customer_email == shopify_payload_dict["email"]
        assert len(result.line_items) == len(shopify_payload_dict["line_items"])

    def test_monetary_values_are_decimal(self, shopify_payload_dict):
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        assert isinstance(result.total_amount, Decimal)
        assert isinstance(result.subtotal_amount, Decimal)
        assert isinstance(result.tax_amount, Decimal)
        for li in result.line_items:
            assert isinstance(li.unit_price, Decimal)
            assert isinstance(li.total_price, Decimal)

    def test_missing_optional_fields(self, shopify_payload_dict):
        """Missing shipping_address should reduce confidence score."""
        shopify_payload_dict["shipping_address"] = None
        shopify_payload_dict["customer"] = None
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        assert result.shipping_address is None
        assert result.metadata["agent_flags"]["confidence_score"] < 1.0
        assert result.metadata["agent_flags"]["requires_review"] is True

    def test_line_item_total_mismatch(self, shopify_payload_dict):
        """Modifying a price to create mismatch should flag for review."""
        shopify_payload_dict["line_items"][0]["price"] = "9999.00"
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        assert result.metadata["agent_flags"]["requires_review"] is True
        assert result.metadata["agent_flags"]["confidence_score"] < 1.0
        assert "mismatch" in (result.metadata["agent_flags"]["review_reason"] or "")

    def test_fulfillment_status_mapping(self, shopify_payload_dict):
        """null -> PENDING, 'fulfilled' -> SHIPPED."""
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        # Default fixture has null fulfillment_status on line items
        for li in result.line_items:
            assert li.fulfillment_status == FulfillmentStatus.PENDING

    def test_fulfilled_order(self, shopify_payload_dict):
        for item in shopify_payload_dict["line_items"]:
            item["fulfillment_status"] = "fulfilled"
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        for li in result.line_items:
            assert li.fulfillment_status == FulfillmentStatus.SHIPPED

    def test_invalid_decimal_raises_error(self, shopify_payload_dict):
        shopify_payload_dict["total_price"] = "not_a_number"
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        with pytest.raises(TransformationError):
            transform_shopify_order(order)

    def test_metadata_structure(self, shopify_payload_dict):
        order = ShopifyOrder.model_validate(shopify_payload_dict)
        result = transform_shopify_order(order)

        meta = result.metadata
        assert "source_specific_fields" in meta
        assert "ingestion_stats" in meta
        assert "agent_flags" in meta
        assert meta["source_specific_fields"]["shopify_financial_status"] == "paid"
