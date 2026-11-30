"""
tests/test_send_run_summary_dedup.py
======================================
NEW (v10.9.1): reproduces a real bug found live 2026-09-06 -- two
columns dropped from the same table in the same run correctly minted
two independent SCHEMA_DRIFT change_ids (per the v10.8/v10.9 per-column
redesign), but _fetch_alerts()'s dedup query collapsed them into ONE
alert, silently dropping the other, because its PARTITION BY key
(source_system, source_table, alert_type) couldn't distinguish "two
genuinely different issues" from "the same issue reported twice by a
job-task retry" -- which is what that dedup exists to collapse.

Fix: pipeline_alerts gained a change_id column, and the dedup partition
key now includes it. This test drives _fetch_alerts() against a mocked
SparkSession and asserts on the SQL text issued (consistent with this
project's existing style for schema_registry.py's SQL-shape tests),
since the actual dedup happens inside the SQL itself (ROW_NUMBER() /
PARTITION BY), not in Python.
"""

from __future__ import annotations

from unittest.mock import MagicMock

from databricks_poc.scripts.send_run_summary import _fetch_alerts


def test_fetch_alerts_partitions_by_change_id_not_just_table_and_type():
    """The dedup query issued by _fetch_alerts() must PARTITION BY
    change_id in addition to (source_system, source_table, alert_type)
    -- otherwise two independent SCHEMA_DRIFT alerts for the same table
    (different change_ids, e.g. one per affected column) collapse into
    one and the Teams summary silently drops the other."""
    mock_spark = MagicMock()
    mock_spark.sql.return_value.collect.return_value = []

    _fetch_alerts(mock_spark, "20260906-210000")

    issued_sql = mock_spark.sql.call_args[0][0]
    assert "PARTITION BY source_system, source_table, alert_type, change_id" in issued_sql
    # The old, too-coarse partition key must NOT be what's actually issued.
    assert "PARTITION BY source_system, source_table, alert_type\n" not in issued_sql
    # change_id must be selected so the caller/summary has it available.
    assert "change_id" in issued_sql