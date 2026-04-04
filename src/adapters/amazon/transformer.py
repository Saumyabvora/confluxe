from src.adapters.amazon.schemas import AmazonOrder
from src.domain.schemas import UnifiedOrderCreate


def transform_amazon_order(amazon_order: AmazonOrder) -> UnifiedOrderCreate:
    """
    Transform Amazon SP-API order to unified model.

    Field mapping (to be implemented):
      AmazonOrderId           -> external_order_id
      PurchaseDate            -> placed_at (parse ISO 8601)
      OrderTotal.Amount       -> total_amount (Decimal from string)
      OrderTotal.CurrencyCode -> currency
      ShippingAddress          -> shipping_address (restructure PascalCase to snake_case dict)
      BuyerInfo.BuyerEmail    -> customer_email
      BuyerInfo.BuyerName     -> customer_name
      OrderStatus              -> status mapping:
                                  Pending -> RECEIVED
                                  Unshipped/PartiallyShipped -> PROCESSING
                                  Shipped -> FULFILLED
                                  Canceled -> FAILED
      OrderItems[].SellerSKU  -> line_item.sku
      OrderItems[].Title      -> line_item.product_name
      OrderItems[].QuantityOrdered -> line_item.quantity
      OrderItems[].ItemPrice.Amount -> line_item.unit_price

    Note: IsGift is a string ("true"/"false"), not boolean — handle in variant_info.
    Note: Requires separate GetOrderItems call; assumes items pre-fetched.
    Note: PII fields require Restricted Data Token (RDT).
    """
    raise NotImplementedError(
        "Amazon SP-API adapter is stubbed. "
        "Implementation requires LWA OAuth 2.0 authentication and "
        "Restricted Data Tokens for PII fields (ShippingAddress, BuyerInfo)."
    )
