import hashlib
import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from mcp.shared.memory import create_connected_server_and_client_session

from src.agent.mcp_server import AgentMCPTools, create_mcp_server
from src.agent.schemas import ContextSection
from src.domain.enums import (
    EventSource,
    EventType,
    ExceptionType,
    FulfillmentStatus,
    OrderStatus,
    ProcessingStatus,
    Severity,
    SourceChannel,
)
from src.domain.models import OrderEvent, OrderLineItem, RawIngest, UnifiedOrder


@pytest_asyncio.fixture
async def mcp_seeded_order(session_factory):
    """Create an order with one retryable open exception."""
    async with session_factory() as session:
        now = datetime.now(timezone.utc)
        order = UnifiedOrder(
            id=uuid.uuid4(),
            external_order_id="MCP-TEST-001",
            source_channel=SourceChannel.SHOPIFY,
            status=OrderStatus.FAILED,
            customer_email="mcp-agent@example.com",
            customer_name="MCP Agent",
            currency="INR",
            total_amount=5000.00,
            subtotal_amount=4500.00,
            tax_amount=337.50,
            shipping_amount=162.50,
            discount_amount=0,
            placed_at=now,
            metadata_={"agent_flags": {"requires_review": True}},
        )
        session.add(order)
        await session.flush()

        raw_ingest = RawIngest(
            order_id=order.id,
            source_channel=SourceChannel.SHOPIFY,
            raw_payload='{"id": "MCP-TEST-001", "email": "mcp-agent@example.com"}',
            content_type="application/json",
            received_at=now - timedelta(minutes=20),
            checksum="mcp-agent-checksum",
            processing_status=ProcessingStatus.PROCESSED,
        )
        session.add(raw_ingest)

        line_item = OrderLineItem(
            order_id=order.id,
            external_line_item_id="MCP-LI-1",
            sku="MCP-SKU",
            product_name="MCP Product",
            quantity=1,
            unit_price=4500.00,
            total_price=4500.00,
            fulfillment_status=FulfillmentStatus.PENDING,
        )
        session.add(line_item)

        exception = OrderEvent(
            order_id=order.id,
            event_type=EventType.RATE_LIMIT_HIT,
            source=EventSource.SYSTEM,
            severity=Severity.WARNING,
            title="Rate limit exceeded",
            exception_type=ExceptionType.RATE_LIMIT_HIT,
            resolved=False,
            created_at=now - timedelta(minutes=10),
            metadata_={
                "adapter_name": "shopify",
                "correlation_id": "corr-agent-mcp",
                "retry_count": 1,
            },
        )
        session.add(exception)

        await session.commit()
        return {
            "order_id": order.id,
            "exception_id": exception.id,
            "raw_payload": raw_ingest.raw_payload,
        }


class TestAgentMCPTools:
    @pytest.mark.asyncio
    async def test_tools_cover_agent_exception_loop(
        self,
        session_factory,
        mcp_seeded_order,
    ):
        tools = AgentMCPTools(session_factory)

        work_items = await tools.list_work_items(limit=1)
        assert work_items["next_cursor"] is None
        assert len(work_items["items"]) == 1
        item = work_items["items"][0]
        assert item["id"] == str(mcp_seeded_order["exception_id"])
        assert item["order_id"] == str(mcp_seeded_order["order_id"])
        assert item["action"]["action_type"] == "retry_ingest"

        context = await tools.get_order_context(
            mcp_seeded_order["order_id"],
            sections=[ContextSection.SUMMARY, ContextSection.RAW, ContextSection.DIFF],
        )
        assert context["sections"] == ["summary", "raw", "diff"]
        assert context["summary"]["customer_email"] == "[REDACTED_EMAIL]"
        assert context["raw"][0]["payload_sha256"] == hashlib.sha256(
            mcp_seeded_order["raw_payload"].encode("utf-8")
        ).hexdigest()
        assert "timeline" not in context
        assert "next_step_hints" in context

        retry = await tools.retry_ingest(
            mcp_seeded_order["exception_id"],
            notes="Scheduled from MCP tool.",
        )
        retry_again = await tools.retry_ingest(
            mcp_seeded_order["exception_id"],
            notes="Scheduled from MCP tool.",
        )
        assert retry == retry_again
        assert retry["action_type"] == "retry_ingest"
        assert retry["exception_id"] == str(mcp_seeded_order["exception_id"])
        assert retry["order_id"] == str(mcp_seeded_order["order_id"])

        summary_before_resolve = await tools.get_exception_summary()
        assert summary_before_resolve["total_open"] == 1

        resolved = await tools.resolve_exception(
            mcp_seeded_order["exception_id"],
            resolution_notes="Rate-limit retry was scheduled.",
        )
        assert resolved["status"] == "resolved"
        assert resolved["exception_id"] == str(mcp_seeded_order["exception_id"])

        summary_after_resolve = await tools.get_exception_summary()
        assert summary_after_resolve["total_open"] == 0

    @pytest.mark.asyncio
    async def test_rejects_invalid_view(self, session_factory):
        tools = AgentMCPTools(session_factory)

        with pytest.raises(ValueError, match="Invalid work item view"):
            await tools.list_work_items(view="raw")

    @pytest.mark.asyncio
    async def test_list_work_items_accepts_queue_filters(
        self,
        session_factory,
        mcp_seeded_order,
    ):
        async with session_factory() as session:
            now = datetime.now(timezone.utc)
            ebay_order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="MCP-EBAY-WORK-001",
                source_channel=SourceChannel.EBAY,
                status=OrderStatus.FAILED,
                customer_email="buyer@example.com",
                customer_name="Ebay Buyer",
                currency="USD",
                total_amount=25.00,
                subtotal_amount=25.00,
                tax_amount=0,
                shipping_amount=0,
                discount_amount=0,
                placed_at=now,
            )
            session.add(ebay_order)
            await session.flush()

            session.add(
                OrderEvent(
                    order_id=ebay_order.id,
                    event_type=EventType.VALIDATION_FAILED,
                    source=EventSource.SYSTEM,
                    severity=Severity.ERROR,
                    title="Newer eBay validation failure",
                    exception_type=ExceptionType.VALIDATION_ERROR,
                    resolved=False,
                    created_at=now + timedelta(minutes=1),
                    metadata_={"adapter_name": "ebay"},
                )
            )
            await session.commit()

        tools = AgentMCPTools(session_factory)

        work_items = await tools.list_work_items(
            source_channel="shopify",
            severity="warning",
            limit=1,
        )

        assert len(work_items["items"]) == 1
        assert work_items["items"][0]["id"] == str(mcp_seeded_order["exception_id"])
        assert work_items["items"][0]["order_id"] == str(mcp_seeded_order["order_id"])

    @pytest.mark.asyncio
    async def test_retry_ingest_rejects_resolved_exception(
        self,
        session_factory,
        mcp_seeded_order,
    ):
        tools = AgentMCPTools(session_factory)
        await tools.resolve_exception(
            mcp_seeded_order["exception_id"],
            resolution_notes="Resolved before stale retry.",
        )

        with pytest.raises(ValueError, match="already resolved"):
            await tools.retry_ingest(
                mcp_seeded_order["exception_id"],
                idempotency_key="stale-mcp-retry",
            )

    @pytest.mark.asyncio
    async def test_summary_uses_order_channel_without_adapter_metadata(
        self,
        session_factory,
        mcp_seeded_order,
    ):
        async with session_factory() as session:
            now = datetime.now(timezone.utc)
            ebay_order = UnifiedOrder(
                id=uuid.uuid4(),
                external_order_id="MCP-EBAY-SUMMARY-001",
                source_channel=SourceChannel.EBAY,
                status=OrderStatus.FAILED,
                customer_email="buyer@example.com",
                customer_name="Ebay Buyer",
                currency="USD",
                total_amount=25.00,
                subtotal_amount=25.00,
                tax_amount=0,
                shipping_amount=0,
                discount_amount=0,
                placed_at=now,
            )
            session.add(ebay_order)
            await session.flush()

            session.add(
                OrderEvent(
                    order_id=ebay_order.id,
                    event_type=EventType.VALIDATION_FAILED,
                    source=EventSource.SYSTEM,
                    severity=Severity.ERROR,
                    title="eBay validation failure without adapter metadata",
                    exception_type=ExceptionType.VALIDATION_ERROR,
                    resolved=False,
                    created_at=now,
                )
            )
            await session.commit()

        summary = await AgentMCPTools(session_factory).get_exception_summary()

        assert summary["by_channel"]["shopify"] == 1
        assert summary["by_channel"]["ebay"] == 1
        assert "unknown" not in summary["by_channel"]


class TestAgentMCPServer:
    @pytest.mark.asyncio
    async def test_server_exposes_typed_order_tools(self, session_factory):
        mcp = create_mcp_server(session_factory)

        async with create_connected_server_and_client_session(
            mcp._mcp_server,
            raise_exceptions=True,
        ) as session:
            tools = await session.list_tools()
            summary = await session.call_tool("get_exception_summary", {})

        tool_names = {tool.name for tool in tools.tools}
        assert {
            "list_work_items",
            "get_order_context",
            "resolve_exception",
            "retry_ingest",
            "get_exception_summary",
        }.issubset(tool_names)

        get_context_tool = next(
            tool for tool in tools.tools if tool.name == "get_order_context"
        )
        list_work_items_tool = next(
            tool for tool in tools.tools if tool.name == "list_work_items"
        )
        assert get_context_tool.inputSchema["properties"]["order_id"]["format"] == "uuid"
        assert "sections" in get_context_tool.inputSchema["properties"]
        assert "source_channel" in list_work_items_tool.inputSchema["properties"]
        assert "severity" in list_work_items_tool.inputSchema["properties"]
        assert "exception_type" in list_work_items_tool.inputSchema["properties"]
        assert summary.isError is False
        assert json.loads(summary.content[0].text)["total_open"] == 0
