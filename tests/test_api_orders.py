import uuid

import pytest


class TestOrdersAPI:
    @pytest.mark.asyncio
    async def test_list_orders_empty(self, client):
        response = await client.get("/orders/")
        assert response.status_code == 200
        assert response.json() == []

    @pytest.mark.asyncio
    async def test_list_orders_with_data(self, client, shopify_payload):
        # Ingest an order first
        await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )

        response = await client.get("/orders/")
        assert response.status_code == 200
        orders = response.json()
        assert len(orders) >= 1
        assert orders[0]["source_channel"] == "shopify"

    @pytest.mark.asyncio
    async def test_list_orders_filter_source_channel(self, client, shopify_payload):
        await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )

        response = await client.get("/orders/", params={"source_channel": "amazon"})
        assert response.status_code == 200
        assert response.json() == []

    @pytest.mark.asyncio
    async def test_list_orders_pagination(self, client, shopify_payload):
        await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )

        response = await client.get("/orders/", params={"limit": 1, "offset": 0})
        assert response.status_code == 200
        assert len(response.json()) <= 1

    @pytest.mark.asyncio
    async def test_get_order_success(self, client, shopify_payload):
        # Ingest
        resp = await client.post(
            "/webhooks/shopify/orders",
            content=shopify_payload,
            headers={"content-type": "application/json"},
        )
        order_id = resp.json()["order_id"]

        # Retrieve
        response = await client.get(f"/orders/{order_id}")
        assert response.status_code == 200
        data = response.json()
        assert data["id"] == order_id
        assert len(data["line_items"]) > 0

    @pytest.mark.asyncio
    async def test_get_order_not_found(self, client):
        fake_id = str(uuid.uuid4())
        response = await client.get(f"/orders/{fake_id}")
        assert response.status_code == 404
