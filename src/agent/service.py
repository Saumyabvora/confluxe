"""Agent service — placeholder for agent-ready exception tracking."""

from src.domain.service import OrderService


class AgentService:
    """Placeholder agent service. Will be fully implemented by the agent wave."""

    def __init__(self, order_service: OrderService) -> None:
        self.order_service = order_service
