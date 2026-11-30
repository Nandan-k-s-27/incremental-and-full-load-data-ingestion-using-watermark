"""
tests/test_logger.py
=====================
NEW (v10.10): tests that log_run() inserts run_id via CAST(... AS
BIGINT) rather than a plain quoted string literal, matching
pipeline_log.run_id's new BIGINT type (run_id format changed from a
dash-separated timestamp+suffix string to a pure 12-digit
yyyyMMddHHmm IST timestamp -- see sql/
migration_run_id_bigint_recreate.sql). Uses a mocked SparkSession,
consistent with this project's existing style for SQL-shape tests.
"""

from __future__ import annotations

from unittest.mock import MagicMock

from databricks_poc.utils.logger import log_run


def test_log_run_casts_run_id_to_bigint():
    mock_spark = MagicMock()

    log_run(
        mock_spark,
        source_system="AdventureWorksLT",
        source_table="SalesLT.Address",
        load_type="incremental",
        batch_id="batch-123",
        run_id="202609070246",
        status="SUCCESS",
        rows_loaded=10,
    )

    issued_sql = mock_spark.sql.call_args[0][0]
    assert "CAST('202609070246' AS BIGINT)" in issued_sql
    # Must not fall back to inserting run_id as a plain quoted string.
    assert "'202609070246'," not in issued_sql