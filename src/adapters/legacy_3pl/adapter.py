import logging
import xml.etree.ElementTree as ET
from typing import Optional

from src.adapters.legacy_3pl.schemas import ThreePLOrder
from src.adapters.legacy_3pl.transformer import transform_3pl_order
from src.domain.schemas import UnifiedOrderCreate

logger = logging.getLogger(__name__)

try:
    from src.adapters.base import OrderAdapter
except ImportError:
    from abc import ABC, abstractmethod
    class OrderAdapter(ABC):
        @property
        @abstractmethod
        def channel_name(self) -> str: pass
        @abstractmethod
        async def validate_payload(self, raw_payload: bytes, *, headers: dict | None = None) -> tuple[bool, Optional[str]]: pass
        @abstractmethod
        async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate: pass
        @abstractmethod
        async def acknowledge(self, external_order_id: str) -> bool: pass


class Legacy3PLAdapter(OrderAdapter):
    """Stubbed adapter for legacy 3PL systems using XML over FTP/directory polling."""

    @property
    def channel_name(self) -> str:
        """Return 'legacy_3pl' as the channel identifier."""
        return "legacy_3pl"

    async def validate_payload(
        self, raw_payload: bytes, *, headers: dict | None = None
    ) -> tuple[bool, Optional[str]]:
        """Validate XML structure for required order elements."""
        try:
            root = ET.fromstring(raw_payload)
            if root.tag != "Order":
                return False, f"Expected <Order> root element, got <{root.tag}>"
            if root.find("OrderHeader") is None:
                return False, "Missing required <OrderHeader> element"
            if root.find("LineItems") is None:
                return False, "Missing required <LineItems> element"
            return True, None
        except ET.ParseError as e:
            return False, f"XML parse error: {e}"

    async def transform(self, raw_payload: bytes) -> UnifiedOrderCreate:
        """Transform 3PL XML order to unified model (stubbed)."""
        parsed = self._parse_xml_to_dict(raw_payload)
        order = ThreePLOrder.model_validate(parsed)
        return transform_3pl_order(order)

    async def acknowledge(self, external_order_id: str) -> bool:
        """No-op — 3PL acknowledgement handled externally."""
        # 3PL acknowledgement would typically be a status file drop or API callback
        return True

    def _parse_xml_to_dict(self, raw: bytes) -> dict:
        """Parse XML order into a dict matching ThreePLOrder schema."""
        root = ET.fromstring(raw)
        header = root.find("OrderHeader")

        # Parse customer info
        customer_el = header.find("CustomerInfo") if header is not None else None
        customer_info = {}
        if customer_el is not None:
            customer_info = {
                "name": (customer_el.findtext("Name") or "").strip(),
                "email": (customer_el.findtext("Email") or "").strip() or None,
                "phone": (customer_el.findtext("Phone") or "").strip() or None,
            }

        # Parse line items
        line_items = []
        items_el = root.find("LineItems")
        if items_el is not None:
            for item in items_el.findall("Item"):
                line_items.append({
                    "sku": item.get("sku", ""),
                    "description": item.get("description", ""),
                    "quantity": int(item.get("quantity", "0")),
                    "unit_price": item.get("unitPrice", "0"),
                    "currency": item.get("currency", "INR"),
                })

        # Parse shipping
        shipping_el = root.find("ShippingDetails")
        shipping_details = None
        if shipping_el is not None:
            addr_el = shipping_el.find("Address")
            address = None
            if addr_el is not None:
                address = {
                    "line1": (addr_el.findtext("Line1") or "").strip() or None,
                    "line2": (addr_el.findtext("Line2") or "").strip() or None,
                    "city": (addr_el.findtext("City") or "").strip() or None,
                    "state": (addr_el.findtext("State") or "").strip() or None,
                    "postal_code": (addr_el.findtext("PostalCode") or "").strip() or None,
                    "country": (addr_el.findtext("Country") or "").strip() or None,
                }
            shipping_details = {
                "method": (shipping_el.findtext("Method") or "").strip() or None,
                "carrier": (shipping_el.findtext("Carrier") or "").strip() or None,
                "address": address,
            }

        # Parse order total
        total_el = root.find("OrderTotal")
        order_total = total_el.text.strip() if total_el is not None and total_el.text else None

        return {
            "order_number": (header.findtext("OrderNumber") or "").strip() if header else "",
            "order_date": (header.findtext("OrderDate") or "").strip() if header else "",
            "order_type": (header.findtext("OrderType") or "").strip() or None if header else None,
            "customer_info": customer_info,
            "line_items": line_items,
            "shipping_details": shipping_details,
            "order_total": order_total,
            "currency": total_el.get("currency", "INR") if total_el is not None else "INR",
        }
