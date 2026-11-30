import pytest

from databricks_poc.ingestion.ingest_incremental import _safe_watermark_literal


def test_safe_watermark_literal_accepts_valid_timestamp():
    assert _safe_watermark_literal("2026-07-29T06:00:00") == "2026-07-29T06:00:00"


def test_safe_watermark_literal_accepts_sentinel():
    assert _safe_watermark_literal("1900-01-01T00:00:00") == "1900-01-01T00:00:00"


@pytest.mark.parametrize(
    "malicious_input",
    [
        "2026-01-01'; DROP TABLE bronze.Customer; --",
        "' OR '1'='1",
        "2026-01-01T00:00:00; SELECT * FROM secrets",
        "",
        "not-a-timestamp-at-all-and-way-too-long-for-the-pattern",
    ],
)
def test_safe_watermark_literal_rejects_malformed_input(malicious_input):
    with pytest.raises(ValueError):
        _safe_watermark_literal(malicious_input)
