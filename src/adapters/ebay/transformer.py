"""Transform eBay order payload into unified order model."""

import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from dateutil.parser import isoparse

from src.adapters.ebay.schemas import (
    EbayContactAddress,
    EbayLineItem,
    EbayMoney,
    EbayOrder,
)
from src.domain.enums import FulfillmentStatus, SourceChannel
from src.domain.exceptions import TransformationError
from src.domain.schemas import OrderLineItemCreate, UnifiedOrderCreate

logger = logging.getLogger(__name__)

_FULFILLMENT_STATUS_MAP = {
    None: FulfillmentStatus.PENDING,
    "NOT_STARTED": FulfillmentStatus.PENDING,
    "IN_PROGRESS": FulfillmentStatus.PENDING,
    "FULFILLED": FulfillmentStatus.SHIPPED,
    "FULFILLED_WITHOUT_TRACKING": FulfillmentStatus.SHIPPED,
    "CANCELLED": FulfillmentStatus.CANCELLED,
}


def _safe_decimal(value: str, field_name: str) -> Decimal:
    try:
        return Decimal(value)
    except (InvalidOperation, ValueError) as e:
        raise TransformationError(
            f"Invalid decimal value for {field_name}: {value!r}",
            adapter_name="ebay",
        ) from e


def _money_amount(
    money: EbayMoney | None,
    field_name: str,
    default: Decimal | None = None,
) -> Decimal:
    if money is None:
        if default is not None:
            return default
        raise TransformationError(
            f"Missing monetary value for {field_name}",
            adapter_name="ebay",
        )
    return _safe_decimal(money.value, field_name)


def _address_to_dict(address: EbayContactAddress | None, *, name: str | None = None) -> dict | None:
    if not address:
        return None
    return {
        "name": name,
        "address1": address.addressLine1,
        "address2": address.addressLine2,
        "city": address.city,
        "province": address.stateOrProvince,
        "province_code": address.stateOrProvince,
        "country": address.countryCode,
        "country_code": address.countryCode,
        "zip": address.postalCode,
    }


def _shipping_details(ebay_order: EbayOrder) -> tuple[dict | None, str | None, str | None]:
    for instruction in ebay_order.fulfillmentStartInstructions:
        if instruction.fulfillmentInstructionsType not in (None, "SHIP_TO"):
            continue
        if not instruction.shippingStep or not instruction.shippingStep.shipTo:
            continue

        ship_to = instruction.shippingStep.shipTo
        address = _address_to_dict(ship_to.contactAddress, name=ship_to.fullName)
        if address:
            address.update(
                {
                    "company": ship_to.companyName,
                    "phone": ship_to.primaryPhone.phoneNumber if ship_to.primaryPhone else None,
                    "email": ship_to.email,
                }
            )
        return address, ship_to.fullName, ship_to.email
    return None, None, None


def _line_item_tax_total(item: EbayLineItem) -> Decimal:
    return sum(
        (_money_amount(tax.amount, "line_item.tax.amount", Decimal("0")) for tax in item.taxes),
        Decimal("0"),
    )


def _transform_line_item(item: EbayLineItem) -> OrderLineItemCreate:
    total_price = _money_amount(item.total, "line_item.total") if item.total else None
    if item.lineItemCost:
        unit_price = _money_amount(item.lineItemCost, "line_item.lineItemCost")
    elif total_price is not None and item.quantity > 0:
        unit_price = total_price / item.quantity
    else:
        unit_price = _money_amount(item.lineItemCost, "line_item.lineItemCost")

    total_price = _money_amount(
        item.total,
        "line_item.total",
        unit_price * item.quantity,
    )
    return OrderLineItemCreate(
        external_line_item_id=item.lineItemId,
        sku=item.sku or item.legacyItemId or "",
        product_name=item.title,
        quantity=item.quantity,
        unit_price=unit_price,
        total_price=total_price,
        variant_info={
            "legacy_item_id": item.legacyItemId,
            "variation_aspects": item.variationAspects,
            "tax_total": str(_line_item_tax_total(item)),
        },
        fulfillment_status=_FULFILLMENT_STATUS_MAP.get(
            item.lineItemFulfillmentStatus, FulfillmentStatus.PENDING
        ),
    )


def transform_ebay_order(ebay_order: EbayOrder) -> UnifiedOrderCreate:
    """Transform a validated eBay order into a UnifiedOrderCreate schema."""
    try:
        line_items = [_transform_line_item(item) for item in ebay_order.lineItems]
        line_items_total = sum(li.total_price for li in line_items)

        total_amount = _money_amount(ebay_order.pricingSummary.total, "pricingSummary.total")
        subtotal_amount = _money_amount(
            ebay_order.pricingSummary.priceSubtotal,
            "pricingSummary.priceSubtotal",
            line_items_total,
        )
        shipping_amount = _money_amount(
            ebay_order.pricingSummary.deliveryCost,
            "pricingSummary.deliveryCost",
            Decimal("0"),
        )
        tax_amount = _money_amount(
            ebay_order.pricingSummary.tax,
            "pricingSummary.tax",
            sum((_line_item_tax_total(item) for item in ebay_order.lineItems), Decimal("0")),
        )
        if ebay_order.pricingSummary.priceDiscountSubtotal:
            discount_amount = _money_amount(
                ebay_order.pricingSummary.priceDiscountSubtotal,
                "pricingSummary.priceDiscountSubtotal",
            )
        else:
            discount_amount = (
                _money_amount(
                    ebay_order.pricingSummary.priceDiscount,
                    "pricingSummary.priceDiscount",
                    Decimal("0"),
                )
                + _money_amount(
                    ebay_order.pricingSummary.deliveryDiscount,
                    "pricingSummary.deliveryDiscount",
                    Decimal("0"),
                )
            )
        placed_at = isoparse(ebay_order.creationDate)

        shipping_address, shipping_name, shipping_email = _shipping_details(ebay_order)
        customer_email = shipping_email or (ebay_order.buyer.email if ebay_order.buyer else None)
        customer_name = shipping_name or (ebay_order.buyer.username if ebay_order.buyer else None)

        billing_address = None
        if ebay_order.buyer:
            billing_address = _address_to_dict(
                ebay_order.buyer.buyerRegistrationAddress or ebay_order.buyer.taxAddress,
                name=customer_name,
            )

        confidence_score = 1.0
        requires_review = False
        review_reason = None

        if abs(line_items_total - subtotal_amount) > Decimal("0.01"):
            confidence_score = 0.8
            requires_review = True
            review_reason = f"line_item_total_mismatch: computed={line_items_total}, reported={subtotal_amount}"
            logger.warning("Data discrepancy: %s for order %s", review_reason, ebay_order.orderId)

        expected_total = subtotal_amount + shipping_amount + tax_amount - discount_amount
        if abs(expected_total - total_amount) > Decimal("0.01"):
            confidence_score = min(confidence_score, 0.8)
            requires_review = True
            review_reason = (
                review_reason
                or f"order_total_mismatch: computed={expected_total}, reported={total_amount}"
            )
            logger.warning("Data discrepancy: %s for order %s", review_reason, ebay_order.orderId)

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
            "source_raw_status": ebay_order.orderFulfillmentStatus or "NOT_STARTED",
            "source_specific_fields": {
                "ebay_order_payment_status": ebay_order.orderPaymentStatus,
                "ebay_order_fulfillment_status": ebay_order.orderFulfillmentStatus,
                "ebay_cancel_state": ebay_order.cancelStatus.cancelState if ebay_order.cancelStatus else None,
                "ebay_legacy_order_id": ebay_order.legacyOrderId,
                "ebay_marketplace_id": ebay_order.marketplaceId,
                "ebay_seller_id": ebay_order.sellerId,
                "ebay_buyer_username": ebay_order.buyer.username if ebay_order.buyer else None,
                "ebay_last_modified_date": ebay_order.lastModifiedDate,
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
            external_order_id=ebay_order.orderId,
            source_channel=SourceChannel.EBAY,
            customer_email=customer_email,
            customer_name=customer_name,
            shipping_address=shipping_address,
            billing_address=billing_address,
            currency=ebay_order.pricingSummary.total.currency,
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
            f"Failed to transform eBay order: {e}",
            adapter_name="ebay",
        ) from e
