"""MCP tools for agent-driven order exception triage."""

from typing import Any
from uuid import UUID

from mcp.server.fastmcp import FastMCP
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.agent.schemas import (
    AgentActionRequest,
    ContextSection,
    SuggestedActionType,
)
from src.agent.service import (
    DEFAULT_CONTEXT_V2_SECTIONS,
    WorkItemView,
    AgentActionConflict,
    AgentActionInvalid,
    AgentActionNotFound,
    AgentService,
)
from src.database import async_session_factory
from src.domain.enums import ExceptionType, Severity, SourceChannel
from src.domain.service import OrderService


VALID_WORK_ITEM_VIEWS = {"compact", "standard", "full"}


class AgentMCPTools:
    """Typed tool facade over the existing agent service."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        agent_service: AgentService | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.agent_service = agent_service or AgentService(OrderService())

    async def list_work_items(
        self,
        view: WorkItemView = "compact",
        severity: Severity | None = None,
        exception_type: ExceptionType | None = None,
        source_channel: SourceChannel | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """List unresolved exception work items for agent triage."""
        if view not in VALID_WORK_ITEM_VIEWS:
            valid = ", ".join(sorted(VALID_WORK_ITEM_VIEWS))
            raise ValueError(f"Invalid work item view '{view}'. Valid views: {valid}")

        severity = self._normalize_enum(
            severity,
            Severity,
            "severity",
        )
        exception_type = self._normalize_enum(
            exception_type,
            ExceptionType,
            "exception_type",
        )
        source_channel = self._normalize_enum(
            source_channel,
            SourceChannel,
            "source_channel",
        )

        async with self.session_factory() as session:
            page = await self.agent_service.get_work_items(
                session,
                view=view,
                severity=severity,
                exception_type=exception_type,
                source_channel=source_channel,
                limit=limit,
                cursor=cursor,
            )
            return page.model_dump(mode="json")

    async def get_order_context(
        self,
        order_id: UUID,
        sections: list[ContextSection] | None = None,
    ) -> dict[str, Any]:
        """Return redacted context-v2 for a single order."""
        requested_sections = self._normalize_sections(sections)
        async with self.session_factory() as session:
            context = await self.agent_service.get_order_context_v2(
                session,
                order_id,
                requested_sections,
            )
            if context is None:
                raise ValueError(f"Order {order_id} not found")
            return context.model_dump(mode="json", exclude_none=True)

    async def resolve_exception(
        self,
        exception_id: UUID,
        resolved_by: str = "agent",
        resolution_notes: str = "",
    ) -> dict[str, Any]:
        """Resolve an exception and create an audit event."""
        async with self.session_factory() as session:
            result = await self.agent_service.resolve_exception(
                session,
                exception_id,
                resolved_by,
                resolution_notes,
            )
            return result.model_dump(mode="json")

    async def retry_ingest(
        self,
        exception_id: UUID,
        idempotency_key: str | None = None,
        requested_by: str = "agent",
        notes: str = "",
    ) -> dict[str, Any]:
        """Schedule an idempotent retry action for an exception."""
        key = (
            idempotency_key
            or f"agent-action:{exception_id}:{SuggestedActionType.RETRY_INGEST.value}"
        )
        request = AgentActionRequest(
            exception_id=exception_id,
            idempotency_key=key,
            requested_by=requested_by,
            notes=notes,
        )

        async with self.session_factory() as session:
            result = await self.agent_service.execute_action(
                session,
                SuggestedActionType.RETRY_INGEST,
                request,
            )
            return result.model_dump(mode="json")

    async def get_exception_summary(self) -> dict[str, Any]:
        """Return aggregate unresolved exception counts."""
        async with self.session_factory() as session:
            summary = await self.agent_service.get_summary(session)
            return summary.model_dump(mode="json")

    @staticmethod
    def _normalize_sections(
        sections: list[ContextSection] | None,
    ) -> set[ContextSection]:
        if sections is None:
            return set(DEFAULT_CONTEXT_V2_SECTIONS)
        if not sections:
            raise ValueError("sections must include at least one context section")

        normalized = set()
        invalid = []
        for section in sections:
            try:
                normalized.add(ContextSection(section))
            except ValueError:
                invalid.append(str(section))

        if invalid:
            valid = ", ".join(section.value for section in ContextSection)
            raise ValueError(
                f"Invalid context sections: {', '.join(invalid)}. Valid sections: {valid}"
            )
        return normalized

    @staticmethod
    def _normalize_enum(value, enum_type, label):
        if value is None or isinstance(value, enum_type):
            return value
        try:
            return enum_type(value)
        except ValueError as exc:
            valid = ", ".join(item.value for item in enum_type)
            raise ValueError(
                f"Invalid {label} '{value}'. Valid values: {valid}"
            ) from exc


def create_mcp_server(
    session_factory: async_sessionmaker[AsyncSession] = async_session_factory,
    agent_service: AgentService | None = None,
) -> FastMCP:
    """Create the MCP server that exposes typed order exception tools."""
    tools = AgentMCPTools(session_factory, agent_service)
    mcp = FastMCP("Universal Order Ingestion Agent", json_response=True)

    @mcp.tool()
    async def list_work_items(
        view: WorkItemView = "compact",
        severity: Severity | None = None,
        exception_type: ExceptionType | None = None,
        source_channel: SourceChannel | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """List unresolved order exception work items."""
        return await tools.list_work_items(
            view=view,
            severity=severity,
            exception_type=exception_type,
            source_channel=source_channel,
            limit=limit,
            cursor=cursor,
        )

    @mcp.tool()
    async def get_order_context(
        order_id: UUID,
        sections: list[ContextSection] | None = None,
    ) -> dict[str, Any]:
        """Get redacted context-v2 for an order."""
        return await tools.get_order_context(order_id=order_id, sections=sections)

    @mcp.tool()
    async def resolve_exception(
        exception_id: UUID,
        resolved_by: str = "agent",
        resolution_notes: str = "",
    ) -> dict[str, Any]:
        """Resolve an order exception with audit notes."""
        return await tools.resolve_exception(
            exception_id=exception_id,
            resolved_by=resolved_by,
            resolution_notes=resolution_notes,
        )

    @mcp.tool()
    async def retry_ingest(
        exception_id: UUID,
        idempotency_key: str | None = None,
        requested_by: str = "agent",
        notes: str = "",
    ) -> dict[str, Any]:
        """Schedule an idempotent retry for an order exception."""
        try:
            return await tools.retry_ingest(
                exception_id=exception_id,
                idempotency_key=idempotency_key,
                requested_by=requested_by,
                notes=notes,
            )
        except (AgentActionConflict, AgentActionInvalid, AgentActionNotFound) as exc:
            raise ValueError(str(exc)) from exc

    @mcp.tool()
    async def get_exception_summary() -> dict[str, Any]:
        """Return aggregate unresolved exception counts."""
        return await tools.get_exception_summary()

    return mcp


mcp = create_mcp_server()


if __name__ == "__main__":
    mcp.run(transport="stdio")
