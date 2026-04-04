from src.domain.exceptions import (
    DuplicateIngestError,
    IngestionError,
    RateLimitError,
    TransformationError,
    ValidationError,
)


class TestExceptions:
    def test_ingestion_error_attributes(self):
        err = IngestionError("test msg", adapter_name="shopify", raw_data={"k": "v"})
        assert str(err) == "test msg"
        assert err.adapter_name == "shopify"
        assert err.raw_data == {"k": "v"}

    def test_ingestion_error_defaults(self):
        err = IngestionError("msg")
        assert err.adapter_name == ""
        assert err.raw_data is None

    def test_validation_error_is_ingestion_error(self):
        err = ValidationError("bad payload", adapter_name="shopify")
        assert isinstance(err, IngestionError)

    def test_transformation_error_is_ingestion_error(self):
        err = TransformationError("transform failed")
        assert isinstance(err, IngestionError)

    def test_rate_limit_error_is_ingestion_error(self):
        err = RateLimitError("rate limited")
        assert isinstance(err, IngestionError)

    def test_duplicate_ingest_error_is_ingestion_error(self):
        err = DuplicateIngestError("duplicate", adapter_name="amazon")
        assert isinstance(err, IngestionError)
        assert err.adapter_name == "amazon"
