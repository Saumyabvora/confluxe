import pytest
from unittest.mock import AsyncMock, patch


class TestHealthEndpoint:
    @pytest.mark.asyncio
    async def test_health_check_healthy(self, client):
        response = await client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert data["database"] == "healthy"
        assert "adapters" in data

    @pytest.mark.asyncio
    async def test_health_check_db_unhealthy(self, test_app):
        """When DB query fails, status should be degraded."""
        from httpx import ASGITransport, AsyncClient
        from src.database import get_session

        async def _broken_session():
            session = AsyncMock()
            session.execute = AsyncMock(side_effect=Exception("connection refused"))
            session.rollback = AsyncMock()
            session.close = AsyncMock()
            yield session

        test_app.dependency_overrides[get_session] = _broken_session

        transport = ASGITransport(app=test_app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            response = await c.get("/health")

        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "degraded"
        assert data["database"] == "unhealthy"
