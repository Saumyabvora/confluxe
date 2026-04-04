from src.adapters.legacy_3pl.schemas import ThreePLOrder
from src.domain.schemas import UnifiedOrderCreate


def transform_3pl_order(order: ThreePLOrder) -> UnifiedOrderCreate:
    """
    Transform 3PL XML order to unified model.

    Field mapping (to be implemented):
      OrderNumber             -> external_order_id
      OrderDate               -> placed_at (parse ISO 8601)
      CustomerInfo.name       -> customer_name
      CustomerInfo.email      -> customer_email
      LineItems[].sku         -> line_item.sku
      LineItems[].description -> line_item.product_name
      LineItems[].quantity    -> line_item.quantity
      LineItems[].unit_price  -> line_item.unit_price (Decimal from string)
      ShippingDetails.address -> shipping_address (restructure to dict)
      Compute total_amount    = sum(quantity * unit_price for each line item)

    Note: XML from legacy 3PLs often has inconsistent formatting.
    The transformer should be defensive: trim whitespace, handle missing
    optional fields, normalize date formats.
    """
    raise NotImplementedError(
        "Legacy 3PL adapter is stubbed. "
        "Implementation requires XML parsing with defensive handling "
        "of inconsistent formats from various 3PL providers."
    )
