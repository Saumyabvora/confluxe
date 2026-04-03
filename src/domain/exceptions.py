class IngestionError(Exception):
    """Base for all ingestion pipeline errors."""

    def __init__(
        self,
        message: str,
        *,
        adapter_name: str = "",
        raw_data: dict | None = None,
    ):
        super().__init__(message)
        self.adapter_name = adapter_name
        self.raw_data = raw_data


class ValidationError(IngestionError):
    """Payload failed validation (schema, HMAC, etc.)."""

    pass


class TransformationError(IngestionError):
    """Payload could not be mapped to unified model."""

    pass


class RateLimitError(IngestionError):
    """Vendor API rate limit exceeded."""

    pass


class DuplicateIngestError(IngestionError):
    """Duplicate payload detected via checksum."""

    pass
