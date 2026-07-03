from enum import Enum


class SourceChannel(str, Enum):
    """Origin platform for an ingested order."""

    SHOPIFY = "shopify"
    AMAZON = "amazon"
    EBAY = "ebay"
    LEGACY_3PL = "legacy_3pl"


class OrderStatus(str, Enum):
    """Lifecycle status of a unified order."""

    RECEIVED = "received"
    VALIDATED = "validated"
    PROCESSING = "processing"
    FULFILLED = "fulfilled"
    FAILED = "failed"
    REQUIRES_REVIEW = "requires_review"


class FulfillmentStatus(str, Enum):
    """Shipment status of an individual line item."""

    PENDING = "pending"
    SHIPPED = "shipped"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"
    FAILED = "failed"


class EventType(str, Enum):
    """Categorization of order lifecycle events."""

    INGESTION_STARTED = "ingestion_started"
    INGESTION_COMPLETED = "ingestion_completed"
    VALIDATION_PASSED = "validation_passed"
    VALIDATION_FAILED = "validation_failed"
    TRANSFORMATION_COMPLETED = "transformation_completed"
    TRANSFORMATION_FAILED = "transformation_failed"
    RATE_LIMIT_HIT = "rate_limit_hit"
    RETRY_SCHEDULED = "retry_scheduled"
    RETRY_SUCCEEDED = "retry_succeeded"
    RETRY_EXHAUSTED = "retry_exhausted"
    SOURCE_UNREACHABLE = "source_unreachable"
    FULFILLMENT_UPDATE = "fulfillment_update"
    FULFILLMENT_FAILURE = "fulfillment_failure"
    DATA_DISCREPANCY_DETECTED = "data_discrepancy_detected"
    EXCEPTION_RAISED = "exception_raised"
    EXCEPTION_RESOLVED = "exception_resolved"
    STATUS_CHANGED = "status_changed"


class EventSource(str, Enum):
    """System or channel that produced an event."""

    SYSTEM = "system"
    SHOPIFY_WEBHOOK = "shopify_webhook"
    AMAZON_WEBHOOK = "amazon_webhook"
    EBAY_WEBHOOK = "ebay_webhook"
    LEGACY_3PL_POLL = "legacy_3pl_poll"
    AGENT = "agent"
    MANUAL = "manual"


class Severity(str, Enum):
    """Severity level for order events and exceptions."""

    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class ExceptionType(str, Enum):
    """Classification of actionable exceptions for agent consumption."""

    FULFILLMENT_FAILURE = "fulfillment_failure"
    HANDOFF_FAILURE = "handoff_failure"
    DATA_DISCREPANCY = "data_discrepancy"
    RATE_LIMIT_HIT = "rate_limit_hit"
    VALIDATION_ERROR = "validation_error"
    TRANSFORMATION_ERROR = "transformation_error"
    SOURCE_UNREACHABLE = "source_unreachable"


class ProcessingStatus(str, Enum):
    """Processing state of a raw ingest record."""

    PENDING = "pending"
    PROCESSED = "processed"
    FAILED = "failed"
