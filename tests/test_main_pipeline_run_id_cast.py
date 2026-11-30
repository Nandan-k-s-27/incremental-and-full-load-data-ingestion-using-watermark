"""
tests/test_main_pipeline_run_id_cast.py
=========================================
NEW (v10.10): tests that main_pipeline.py's SQL touchpoints for run_id
(_record_alert()'s INSERT, _maybe_trigger_summary()'s WHERE clause) use
CAST(... AS BIGINT) rather than a plain quoted string literal, matching
pipeline_alerts.run_id / pipeline_log.run_id's new BIGINT type (run_id
format changed from a dash-separated timestamp+suffix string to a pure
12-digit yyyyMMddHHmm IST timestamp -- see sql/
migration_run_id_bigint_recreate.sql). Uses a mocked SparkSession,
consistent with this project's existing style for SQL-shape tests.
"""

from __future__ import annotations

from unittest.mock import MagicMock

from databricks_poc.pipelines.main_pipeline import _maybe_trigger_summary, _record_alert


def test_record_alert_casts_run_id_to_bigint():
    mock_spark = MagicMock()

    _record_alert(
        mock_spark,
        run_id="202609070246",
        source_system="AdventureWorksLT",
        source_table="SalesLT.Address",
        severity="WARNING",
        alert_type="SCHEMA_DRIFT",
        message="some alert",
    )

    issued_sql = mock_spark.sql.call_args[0][0]
    assert "CAST('202609070246' AS BIGINT)" in issued_sql
    assert "'202609070246'," not in issued_sql


def test_maybe_trigger_summary_casts_run_id_to_bigint():
    mock_spark = MagicMock()
    # active_table_count deliberately high so the function returns
    # early after the COUNT check -- no need to mock the Jobs API call.
    mock_spark.sql.return_value.collect.return_value = [{"n": 0}]

    _maybe_trigger_summary(mock_spark, run_id="202609070246", active_table_count=999)

    issued_sql = mock_spark.sql.call_args[0][0]
    assert "WHERE run_id = CAST('202609070246' AS BIGINT)" in issued_sql