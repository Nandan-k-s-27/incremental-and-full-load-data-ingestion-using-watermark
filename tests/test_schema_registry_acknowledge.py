"""
tests/test_schema_registry_acknowledge.py
==========================================
v10.4: tests for the acknowledge-workflow pieces added to
schema_registry.py -- SchemaChangeError now carrying change_id, and the
new acknowledge_schema_change() function. Uses a mocked SparkSession
(via pytest-mock) rather than a real cluster, since these functions'
logic is about *which SQL gets issued*, not Spark execution itself.

MULTI-SOURCE NAMING FIX (CHANGED): both SchemaChangeError and
acknowledge_schema_change() now require source_system as well as
source_table -- updated below.

CHANGED (v10.8): SchemaChangeError's constructor changed shape --
it now takes `changes` (a list of per-category records). Superseded by
v10.9 below (each item is now per-COLUMN, not per-category).

CHANGED (v10.9): granularity moved one level further -- each item in
`changes` is now scoped to a single (category, column) pair, not just
a category. Confirmed as a real gap in v10.8: two columns removed in
the same run, both category="REMOVED", still shared one change_id --
e.g. an unwanted temp column and a genuinely important column, both
dropped by the source in the same run, could only be acknowledged
together. Tests below cover the exact scenario that surfaced this.

test_classify_*.py (test_schema_registry.py) is unaffected by the
SchemaChangeError/acknowledge_schema_change changes and needs no
updates for those.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from databricks_poc.utils.schema_registry import (
    NoPendingSchemaChangeError,
    SchemaChangeError,
    acknowledge_schema_change,
)


def _empty_details(**overrides):
    base = {
        "added": [], "added_nullable": [], "added_not_null": [],
        "removed": [], "retyped": [], "retyped_widened": [],
        "size_increased": [], "size_decreased": [],
    }
    base.update(overrides)
    return base


def test_schema_change_error_carries_change_list():
    """CHANGED (v10.9): SchemaChangeError must expose source_system,
    source_table, and `changes` -- a list of per-COLUMN records, each
    shaped {"category", "column", "severity", "change_id", "details"}.
    main_pipeline.py's except block loops over exc.changes to record
    one alert per independent item."""
    changes = [
        {
            "category": "REMOVED",
            "column": "old_col",
            "severity": "WARNING",
            "change_id": "remove-id-1",
            "details": _empty_details(removed=["old_col"]),
        },
        {
            "category": "RETYPED",
            "column": "col1",
            "severity": "CRITICAL",
            "change_id": "retype-id-2",
            "details": _empty_details(retyped=[("col1", "int", "string")]),
        },
    ]
    exc = SchemaChangeError("AdventureWorksLT", "SalesLT.Foo", changes)

    assert exc.source_system == "AdventureWorksLT"
    assert exc.source_table == "SalesLT.Foo"
    assert exc.changes == changes
    # Overall severity is the HIGHEST across all items.
    assert exc.severity == "CRITICAL"
    # Both change_ids must be visible in the message, since
    # error_message in pipeline_log is just str(exc).
    assert "remove-id-1" in str(exc)
    assert "retype-id-2" in str(exc)
    assert "Removed: old_col" in str(exc)
    assert "col1" in str(exc)
    # source_system must be visible in the message too, so a Teams
    # alert / pipeline_log row is unambiguous across multiple sources.
    assert "AdventureWorksLT.SalesLT.Foo" in str(exc)


def test_acknowledge_raises_when_no_pending_row(mocker):
    """acknowledge_schema_change() must raise NoPendingSchemaChangeError
    -- not silently do nothing -- when the (source_system, source_table,
    change_id) combination doesn't match a pending row (wrong ID,
    already acknowledged, nothing pending at all, or a change_id that
    belongs to a DIFFERENT source_system with the same source_table)."""
    mock_spark = MagicMock()
    # The existence-check SELECT (schema_json/change_category/
    # affected_column/column_metadata_json) returns no rows.
    mock_spark.sql.return_value.collect.return_value = []

    with pytest.raises(NoPendingSchemaChangeError):
        acknowledge_schema_change(mock_spark, "AdventureWorksLT", "SalesLT.Foo", "nonexistent-id")

    # Must not have attempted any supersede/INSERT calls if the
    # existence check failed.
    sql_calls = [c.args[0] for c in mock_spark.sql.call_args_list]
    assert not any("SET status = 'superseded'" in call for call in sql_calls)
    assert not any("INSERT INTO" in call for call in sql_calls)


def test_acknowledge_patches_only_this_column(mocker):
    """CHANGED (v10.9): the core scenario this redesign exists for --
    a table with a still-open RETYPED pending change for one column and
    a separate, still-open REMOVED pending change for a DIFFERENT
    column must NOT be conflated. Acknowledging the RETYPED change_id
    must:
      1. Patch ONLY the retyped column onto the active schema.
      2. Leave the (separately, still-pending) removed column exactly
         as it is in the active baseline -- i.e. NOT silently drop it.
      3. Mark the acknowledged pending row 'acknowledged', not 'active'.
      4. Insert a NEW row as the 'active' baseline -- an UPDATE that
         flips the pending row itself to 'active' must NOT happen.
    """
    active_schema = StructType([
        StructField("column1", IntegerType()),
        StructField("important_column", StringType()),
    ])
    # The pending row recorded at detection time: column1 retyped to
    # string (int -> string is NOT a safe widening -- see
    # _is_safe_widening() -- so it correctly stays a breaking RETYPED
    # item, unlike int -> bigint which is now additive). important_column
    # is simply absent (this is the SEPARATE, still-open REMOVED change
    # for a DIFFERENT column -- not what this change_id is about).
    pending_schema = StructType([
        StructField("column1", StringType()),
    ])

    mock_spark = MagicMock()

    def fake_sql(query, *args, **kwargs):
        result = MagicMock()
        if "SELECT schema_json, change_category, affected_column, column_metadata_json" in query:
            result.collect.return_value = [{
                "schema_json": json.dumps(pending_schema.jsonValue()),
                "change_category": "RETYPED",
                "affected_column": "column1",
                "column_metadata_json": None,
            }]
        elif "SELECT schema_json, column_metadata_json" in query:
            # _get_last_schema_and_metadata()'s lookup of the CURRENT
            # active row.
            result.collect.return_value = [{
                "schema_json": json.dumps(active_schema.jsonValue()),
                "column_metadata_json": None,
            }]
        else:
            result.collect.return_value = []
        return result

    mock_spark.sql.side_effect = fake_sql

    acknowledge_schema_change(mock_spark, "AdventureWorksLT", "SalesLT.Address", "retype-id-2")

    sql_calls = [c.args[0] for c in mock_spark.sql.call_args_list]

    # Old active row(s) were superseded, scoped to this source_system.
    assert any(
        "SET status = 'superseded'" in call and "status = 'active'" in call and "AdventureWorksLT" in call
        for call in sql_calls
    )
    # A NEW row was inserted as the active baseline -- containing the
    # retyped column1 AND still containing important_column (the
    # separately-pending removal must be untouched by this call).
    insert_calls = [call for call in sql_calls if "INSERT INTO" in call and "'active'" in call]
    assert insert_calls, "expected a new 'active' row to be inserted"
    assert "important_column" in insert_calls[0]
    assert "column1" in insert_calls[0]

    # The originally-acknowledged pending row moves to 'acknowledged',
    # NOT 'active' -- it is a historical marker, not the new baseline.
    ack_calls = [
        call for call in sql_calls
        if "SET status = 'acknowledged'" in call and "retype-id-2" in call
    ]
    assert ack_calls, "expected the pending row to move to 'acknowledged'"
    assert not any(
        "SET status = 'active'" in call and "retype-id-2" in call for call in sql_calls
    )


def test_acknowledge_temp_column_drop_leaves_important_column_drop_pending(mocker):
    """NEW (v10.9): reproduces the exact reported scenario -- a source
    manager drops TWO columns in the same run, both category="REMOVED":
    an unwanted temp column and a genuinely important column. These get
    TWO independent change_ids under v10.9 (unlike v10.8, where both
    would have shared one). Acknowledging the temp column's change_id
    must drop ONLY the temp column from the active baseline -- the
    important column must remain present, since its own, separate
    change_id is still unacknowledged."""
    active_schema = StructType([
        StructField("temp_col", StringType()),
        StructField("important_column", StringType()),
        StructField("keep_me", IntegerType()),
    ])
    # Recorded at detection time: BOTH columns already gone from the
    # incoming schema (this is what the source actually sent) -- but
    # THIS pending row's affected_column is specifically "temp_col".
    pending_schema = StructType([
        StructField("keep_me", IntegerType()),
    ])

    mock_spark = MagicMock()

    def fake_sql(query, *args, **kwargs):
        result = MagicMock()
        if "SELECT schema_json, change_category, affected_column, column_metadata_json" in query:
            result.collect.return_value = [{
                "schema_json": json.dumps(pending_schema.jsonValue()),
                "change_category": "REMOVED",
                "affected_column": "temp_col",
                "column_metadata_json": None,
            }]
        elif "SELECT schema_json, column_metadata_json" in query:
            result.collect.return_value = [{
                "schema_json": json.dumps(active_schema.jsonValue()),
                "column_metadata_json": None,
            }]
        else:
            result.collect.return_value = []
        return result

    mock_spark.sql.side_effect = fake_sql

    acknowledge_schema_change(mock_spark, "AdventureWorksLT", "SalesLT.Address", "temp-col-remove-id")

    sql_calls = [c.args[0] for c in mock_spark.sql.call_args_list]
    insert_calls = [call for call in sql_calls if "INSERT INTO" in call and "'active'" in call]
    assert insert_calls, "expected a new 'active' row to be inserted"

    new_active_row_sql = insert_calls[0]
    # temp_col must be GONE from the new baseline.
    assert '"temp_col"' not in new_active_row_sql
    # important_column must STILL be present -- its own, separate
    # change_id for its own removal has not been acknowledged yet.
    assert "important_column" in new_active_row_sql
    assert "keep_me" in new_active_row_sql

    # Only the temp_col change_id was acknowledged.
    assert any(
        "SET status = 'acknowledged'" in call and "temp-col-remove-id" in call
        for call in sql_calls
    )