"""Pydantic v2 models for legacy 3PL XML order payloads (after parsing to dict)."""

from __future__ import annotations

from pydantic import BaseModel


class ThreePLCustomerInfo(BaseModel):
    name: str
    email: str | None = None
    phone: str | None = None


class ThreePLLineItem(BaseModel):
    sku: str
    description: str
    quantity: int
    unit_price: str
    currency: str = "INR"


class ThreePLShippingAddress(BaseModel):
    line1: str | None = None
    line2: str | None = None
    city: str | None = None
    state: str | None = None
    postal_code: str | None = None
    country: str | None = None


class ThreePLShippingDetails(BaseModel):
    method: str | None = None
    carrier: str | None = None
    address: ThreePLShippingAddress | None = None


class ThreePLOrder(BaseModel):
    order_number: str
    order_date: str
    order_type: str | None = None
    customer_info: ThreePLCustomerInfo
    line_items: list[ThreePLLineItem]
    shipping_details: ThreePLShippingDetails | None = None
    order_total: str | None = None
    currency: str = "INR"
