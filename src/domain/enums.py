from enum import Enum


class SourceChannel(str, Enum):
    SHOPIFY = "shopify"
    AMAZON = "amazon"
    LEGACY_3PL = "legacy_3pl"


class OrderStatus(str, Enum):
    RECEIVED = "received"
    VALIDATED = "validated"
    PROCESSING = "processing"
    FULFILLED = "fulfilled"
    FAILED = "failed"
    REQUIRES_REVIEW = "requires_review"


class FulfillmentStatus(str, Enum):
    PENDING = "pending"
    SHIPPED = "shipped"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"
    FAILED = "failed"


class EventType(str, Enum):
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
    SYSTEM = "system"
    SHOPIFY_WEBHOOK = "shopify_webhook"
    AMAZON_WEBHOOK = "amazon_webhook"
    LEGACY_3PL_POLL = "legacy_3pl_poll"
    AGENT = "agent"
    MANUAL = "manual"


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


class ExceptionType(str, Enum):
    FULFILLMENT_FAILURE = "fulfillment_failure"
    HANDOFF_FAILURE = "handoff_failure"
    DATA_DISCREPANCY = "data_discrepancy"
    RATE_LIMIT_HIT = "rate_limit_hit"
    VALIDATION_ERROR = "validation_error"
    TRANSFORMATION_ERROR = "transformation_error"
    SOURCE_UNREACHABLE = "source_unreachable"


class ProcessingStatus(str, Enum):
    PENDING = "pending"
    PROCESSED = "processed"
    FAILED = "failed"
