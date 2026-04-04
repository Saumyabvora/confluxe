import pytest

from src.adapters.legacy_3pl.adapter import Legacy3PLAdapter


@pytest.fixture
def adapter():
    return Legacy3PLAdapter()


VALID_XML = b"""<?xml version="1.0"?>
<Order>
    <OrderHeader>
        <OrderNumber>3PL-001</OrderNumber>
        <OrderDate>2026-04-01T10:00:00Z</OrderDate>
        <CustomerInfo>
            <Name>Test User</Name>
            <Email>test@example.com</Email>
            <Phone>+91-1234567890</Phone>
        </CustomerInfo>
    </OrderHeader>
    <LineItems>
        <Item sku="SKU-1" description="Product 1" quantity="2" unitPrice="500.00" currency="INR" />
    </LineItems>
    <ShippingDetails>
        <Method>Standard</Method>
        <Carrier>BlueDart</Carrier>
        <Address>
            <Line1>123 Test St</Line1>
            <City>Mumbai</City>
            <State>Maharashtra</State>
            <PostalCode>400001</PostalCode>
            <Country>IN</Country>
        </Address>
    </ShippingDetails>
    <OrderTotal currency="INR">1000.00</OrderTotal>
</Order>
"""


class TestLegacy3PLAdapter:
    def test_channel_name(self, adapter):
        assert adapter.channel_name == "legacy_3pl"

    @pytest.mark.asyncio
    async def test_validate_valid_xml(self, adapter):
        valid, error = await adapter.validate_payload(VALID_XML)
        assert valid is True
        assert error is None

    @pytest.mark.asyncio
    async def test_validate_fixture_xml(self, adapter, legacy_3pl_payload):
        valid, error = await adapter.validate_payload(legacy_3pl_payload)
        assert valid is True

    @pytest.mark.asyncio
    async def test_validate_wrong_root(self, adapter):
        xml = b"<NotAnOrder><OrderHeader/><LineItems/></NotAnOrder>"
        valid, error = await adapter.validate_payload(xml)
        assert valid is False
        assert "Expected <Order>" in error

    @pytest.mark.asyncio
    async def test_validate_missing_order_header(self, adapter):
        xml = b"<Order><LineItems><Item/></LineItems></Order>"
        valid, error = await adapter.validate_payload(xml)
        assert valid is False
        assert "OrderHeader" in error

    @pytest.mark.asyncio
    async def test_validate_missing_line_items(self, adapter):
        xml = b"<Order><OrderHeader><OrderNumber>1</OrderNumber></OrderHeader></Order>"
        valid, error = await adapter.validate_payload(xml)
        assert valid is False
        assert "LineItems" in error

    @pytest.mark.asyncio
    async def test_validate_malformed_xml(self, adapter):
        valid, error = await adapter.validate_payload(b"<not valid xml")
        assert valid is False
        assert "XML parse error" in error

    def test_parse_xml_to_dict(self, adapter):
        result = adapter._parse_xml_to_dict(VALID_XML)
        assert result["order_number"] == "3PL-001"
        assert result["customer_info"]["name"] == "Test User"
        assert result["customer_info"]["email"] == "test@example.com"

    def test_parse_xml_line_items(self, adapter):
        result = adapter._parse_xml_to_dict(VALID_XML)
        assert len(result["line_items"]) == 1
        item = result["line_items"][0]
        assert item["sku"] == "SKU-1"
        assert item["quantity"] == 2
        assert item["unit_price"] == "500.00"

    def test_parse_xml_shipping(self, adapter):
        result = adapter._parse_xml_to_dict(VALID_XML)
        shipping = result["shipping_details"]
        assert shipping["method"] == "Standard"
        assert shipping["carrier"] == "BlueDart"
        assert shipping["address"]["city"] == "Mumbai"

    @pytest.mark.asyncio
    async def test_transform_raises_not_implemented(self, adapter):
        with pytest.raises(NotImplementedError):
            await adapter.transform(VALID_XML)

    @pytest.mark.asyncio
    async def test_acknowledge(self, adapter):
        result = await adapter.acknowledge("3PL-001")
        assert result is True
