"""Transform Shopify webhook payload into unified order model."""

import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from dateutil.parser import isoparse

from src.adapters.shopify.schemas import ShopifyLineItem, ShopifyOrder
from src.domain.enums import FulfillmentStatus, SourceChannel
from src.domain.exceptions import TransformationError
from src.domain.schemas import OrderLineItemCreate, UnifiedOrderCreate

logger = logging.getLogger(__name__)

_FULFILLMENT_STATUS_MAP = {
    None: FulfillmentStatus.PENDING,
    "fulfilled": FulfillmentStatus.SHIPPED,
    "partial": FulfillmentStatus.PENDING,
    "restocked": FulfillmentStatus.CANCELLED,
}


def _safe_decimal(value: str, field_name: str) -> Decimal:
    try:
        return Decimal(value)
    except (InvalidOperation, ValueError) as e:
        raise TransformationError(
            f"Invalid decimal value for {field_name}: {value!r}",
            adapter_name="shopify",
        ) from e


def _transform_line_item(item: ShopifyLineItem) -> OrderLineItemCreate:
    unit_price = _safe_decimal(item.price, "line_item.price")
    total_price = unit_price * item.quantity
    return OrderLineItemCreate(
        external_line_item_id=str(item.id),
        sku=item.sku or "",
        product_name=item.title,
        quantity=item.quantity,
        unit_price=unit_price,
        total_price=total_price,
        variant_info={
            "variant_title": item.variant_title,
            "vendor": item.vendor,
            "grams": item.grams,
            "product_id": item.product_id,
            "variant_id": item.variant_id,
        },
        fulfillment_status=_FULFILLMENT_STATUS_MAP.get(
            item.fulfillment_status, FulfillmentStatus.PENDING
        ),
    )


def transform_shopify_order(shopify_order: ShopifyOrder) -> UnifiedOrderCreate:
    """Transform a validated Shopify order into a UnifiedOrderCreate schema."""
    try:
        total_amount = _safe_decimal(shopify_order.total_price, "total_price")
        subtotal_amount = _safe_decimal(shopify_order.subtotal_price, "subtotal_price")
        tax_amount = _safe_decimal(shopify_order.total_tax, "total_tax")
        discount_amount = _safe_decimal(shopify_order.total_discounts, "total_discounts")

        shipping_amount = sum(
            (_safe_decimal(sl.price, "shipping_line.price") for sl in shopify_order.shipping_lines),
            Decimal("0"),
        )

        placed_at = isoparse(shopify_order.created_at)

        # Customer info
        customer_email = shopify_order.email
        customer_name = None
        if shopify_order.customer:
            customer_email = customer_email or shopify_order.customer.email
            parts = filter(None, [shopify_order.customer.first_name, shopify_order.customer.last_name])
            customer_name = " ".join(parts) or None

        shipping_address = shopify_order.shipping_address.model_dump() if shopify_order.shipping_address else None
        billing_address = shopify_order.billing_address.model_dump() if shopify_order.billing_address else None

        line_items = [_transform_line_item(item) for item in shopify_order.line_items]

        # Data discrepancy detection: line item sum vs reported subtotal
        line_items_total = sum(li.total_price for li in line_items)
        confidence_score = 1.0
        requires_review = False
        review_reason = None

        if abs(line_items_total - subtotal_amount) > Decimal("0.01"):
            confidence_score = 0.8
            requires_review = True
            review_reason = f"line_item_total_mismatch: computed={line_items_total}, reported={subtotal_amount}"
            logger.warning("Data discrepancy: %s for order %s", review_reason, shopify_order.id)

        # Reduce confidence for missing fields
        missing_fields = []
        if not shipping_address:
            missing_fields.append("shipping_address")
            confidence_score -= 0.1
        if not customer_email:
            missing_fields.append("customer_email")
            confidence_score -= 0.05
        if missing_fields:
            requires_review = True
            review_reason = review_reason or f"missing_fields: {', '.join(missing_fields)}"

        metadata = {
            "source_raw_status": shopify_order.fulfillment_status or "unfulfilled",
            "source_specific_fields": {
                "shopify_financial_status": shopify_order.financial_status,
                "shopify_tags": shopify_order.tags,
                "shopify_order_name": shopify_order.name,
                "shopify_confirmed": shopify_order.confirmed,
                "shopify_test": shopify_order.test,
                "shopify_gateway": shopify_order.gateway,
                "shopify_discount_codes": [dc.model_dump() for dc in shopify_order.discount_codes],
                "shopify_note": shopify_order.note,
                "shopify_note_attributes": [na.model_dump() for na in shopify_order.note_attributes],
            },
            "ingestion_stats": {
                "total_attempts": 1,
                "total_exceptions": 0,
                "first_ingested_at": datetime.now(timezone.utc).isoformat(),
                "last_exception_at": None,
            },
            "agent_flags": {
                "requires_review": requires_review,
                "review_reason": review_reason,
                "confidence_score": max(0.0, confidence_score),
            },
        }

        return UnifiedOrderCreate(
            external_order_id=str(shopify_order.id),
            source_channel=SourceChannel.SHOPIFY,
            customer_email=customer_email,
            customer_name=customer_name,
            shipping_address=shipping_address,
            billing_address=billing_address,
            currency=shopify_order.currency,
            total_amount=total_amount,
            subtotal_amount=subtotal_amount,
            tax_amount=tax_amount,
            shipping_amount=shipping_amount,
            discount_amount=discount_amount,
            placed_at=placed_at,
            metadata=metadata,
            line_items=line_items,
        )

    except TransformationError:
        raise
    except Exception as e:
        raise TransformationError(
            f"Failed to transform Shopify order: {e}",
            adapter_name="shopify",
        ) from e
