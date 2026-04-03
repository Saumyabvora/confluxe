"""Pydantic v2 models for Amazon SP-API order payloads."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class AmazonMoney(BaseModel):
    CurrencyCode: str
    Amount: str


class AmazonAddress(BaseModel):
    Name: str | None = None
    AddressLine1: str | None = None
    AddressLine2: str | None = None
    AddressLine3: str | None = None
    City: str | None = None
    StateOrRegion: str | None = None
    PostalCode: str | None = None
    CountryCode: str | None = None
    Phone: str | None = None
    AddressType: str | None = None


class AmazonBuyerInfo(BaseModel):
    BuyerEmail: str | None = None
    BuyerName: str | None = None


class AmazonOrderItem(BaseModel):
    model_config = ConfigDict(extra="allow")

    ASIN: str
    SellerSKU: str | None = None
    OrderItemId: str
    Title: str
    QuantityOrdered: int
    QuantityShipped: int = 0
    ItemPrice: AmazonMoney | None = None
    ItemTax: AmazonMoney | None = None
    ShippingPrice: AmazonMoney | None = None
    PromotionDiscount: AmazonMoney | None = None
    IsGift: str | None = None
    IsTransparency: bool = False


class AmazonOrder(BaseModel):
    model_config = ConfigDict(extra="allow")

    AmazonOrderId: str
    PurchaseDate: str
    LastUpdateDate: str | None = None
    OrderStatus: str
    FulfillmentChannel: str | None = None
    OrderTotal: AmazonMoney | None = None
    ShippingAddress: AmazonAddress | None = None
    BuyerInfo: AmazonBuyerInfo | None = None
    IsBusinessOrder: bool = False
    IsPrime: bool = False
    SalesChannel: str | None = None
    OrderType: str | None = None
    MarketplaceId: str | None = None
    OrderItems: list[AmazonOrderItem] = []
