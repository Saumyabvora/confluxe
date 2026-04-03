"""Pydantic v2 models for Shopify webhook payloads."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class ShopifyAddress(BaseModel):
    first_name: str | None = None
    last_name: str | None = None
    name: str | None = None
    company: str | None = None
    address1: str
    address2: str | None = None
    city: str
    province: str
    province_code: str
    country: str
    country_code: str
    zip: str
    phone: str | None = None
    latitude: float | None = None
    longitude: float | None = None


class ShopifyTaxLine(BaseModel):
    title: str
    price: str
    rate: float
    channel_liable: bool | None = None


class ShopifyDiscountCode(BaseModel):
    code: str
    amount: str
    type: str


class ShopifyShippingLine(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int
    title: str
    price: str
    code: str | None = None
    source: str | None = None
    discounted_price: str | None = None
    tax_lines: list[ShopifyTaxLine] = []


class ShopifyPriceSet(BaseModel):
    shop_money: dict | None = None
    presentment_money: dict | None = None


class ShopifyLineItem(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int
    variant_id: int | None = None
    product_id: int | None = None
    title: str
    variant_title: str | None = None
    name: str
    quantity: int
    price: str
    sku: str = ""
    vendor: str | None = None
    grams: int | None = None
    requires_shipping: bool = True
    taxable: bool = True
    gift_card: bool = False
    fulfillment_service: str | None = None
    fulfillment_status: str | None = None
    fulfillable_quantity: int = 0
    total_discount: str = "0.00"
    tax_lines: list[ShopifyTaxLine] = []
    discount_allocations: list = []
    properties: list = []
    price_set: ShopifyPriceSet | None = None


class ShopifyCustomer(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int
    email: str | None = None
    first_name: str | None = None
    last_name: str | None = None
    orders_count: int | None = None
    state: str | None = None
    total_spent: str | None = None
    tags: str | None = None
    tax_exempt: bool = False


class ShopifyNoteAttribute(BaseModel):
    name: str
    value: str


class ShopifyOrder(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: int
    name: str
    order_number: int
    email: str | None = None
    created_at: str
    currency: str
    total_price: str
    subtotal_price: str
    total_tax: str
    total_discounts: str
    total_line_items_price: str | None = None
    financial_status: str
    fulfillment_status: str | None = None
    confirmed: bool = True
    test: bool = False
    gateway: str | None = None
    tags: str = ""
    note: str | None = None
    buyer_accepts_marketing: bool = False
    customer: ShopifyCustomer | None = None
    line_items: list[ShopifyLineItem]
    shipping_address: ShopifyAddress | None = None
    billing_address: ShopifyAddress | None = None
    shipping_lines: list[ShopifyShippingLine] = []
    tax_lines: list[ShopifyTaxLine] = []
    discount_codes: list[ShopifyDiscountCode] = []
    note_attributes: list[ShopifyNoteAttribute] = []
    fulfillments: list = []
    admin_graphql_api_id: str | None = None
