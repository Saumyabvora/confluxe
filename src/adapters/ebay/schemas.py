"""Pydantic v2 models for eBay order webhook payloads."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict


class EbayMoney(BaseModel):
    value: str
    currency: str


class EbayPhone(BaseModel):
    phoneNumber: str | None = None


class EbayContactAddress(BaseModel):
    addressLine1: str | None = None
    addressLine2: str | None = None
    city: str | None = None
    stateOrProvince: str | None = None
    postalCode: str | None = None
    countryCode: str | None = None


class EbayShipTo(BaseModel):
    model_config = ConfigDict(extra="allow")

    fullName: str | None = None
    companyName: str | None = None
    email: str | None = None
    contactAddress: EbayContactAddress | None = None
    primaryPhone: EbayPhone | None = None


class EbayShippingStep(BaseModel):
    shipTo: EbayShipTo | None = None
    shippingCarrierCode: str | None = None
    shippingServiceCode: str | None = None


class EbayFulfillmentStartInstruction(BaseModel):
    model_config = ConfigDict(extra="allow")

    fulfillmentInstructionsType: str | None = None
    shippingStep: EbayShippingStep | None = None


class EbayBuyer(BaseModel):
    model_config = ConfigDict(extra="allow")

    username: str | None = None
    email: str | None = None
    taxAddress: EbayContactAddress | None = None
    buyerRegistrationAddress: EbayContactAddress | None = None


class EbayTax(BaseModel):
    model_config = ConfigDict(extra="allow")

    amount: EbayMoney
    taxType: str | None = None


class EbayLineItem(BaseModel):
    model_config = ConfigDict(extra="allow")

    lineItemId: str
    legacyItemId: str | None = None
    sku: str | None = None
    title: str
    quantity: int
    lineItemCost: EbayMoney | None = None
    total: EbayMoney | None = None
    lineItemFulfillmentStatus: str | None = None
    taxes: list[EbayTax] = []
    variationAspects: list[dict] = []


class EbayPricingSummary(BaseModel):
    model_config = ConfigDict(extra="allow")

    priceSubtotal: EbayMoney | None = None
    deliveryCost: EbayMoney | None = None
    tax: EbayMoney | None = None
    priceDiscountSubtotal: EbayMoney | None = None
    priceDiscount: EbayMoney | None = None
    deliveryDiscount: EbayMoney | None = None
    total: EbayMoney


class EbayCancelStatus(BaseModel):
    model_config = ConfigDict(extra="allow")

    cancelState: str | None = None


class EbayOrder(BaseModel):
    model_config = ConfigDict(extra="allow")

    orderId: str
    legacyOrderId: str | None = None
    creationDate: str
    lastModifiedDate: str | None = None
    orderFulfillmentStatus: str | None = None
    orderPaymentStatus: str | None = None
    sellerId: str | None = None
    marketplaceId: str | None = None
    buyer: EbayBuyer | None = None
    pricingSummary: EbayPricingSummary
    cancelStatus: EbayCancelStatus | None = None
    fulfillmentStartInstructions: list[EbayFulfillmentStartInstruction] = []
    lineItems: list[EbayLineItem]
