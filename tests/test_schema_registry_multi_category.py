"""
tests/test_schema_registry_multi_category.py
==============================================
NEW (v10.8): end-to-end test for the exact scenario that motivated the
per-category redesign -- a DBA widens one column (int -> bigint) AND
an important column is dropped, BOTH in the same run, for the same
table. Before v10.8 this produced ONE change_id covering both; the
redesign must produce independent, correctly-scoped change records.

CHANGED (v10.9): added a second test for the further gap found in
v10.8 itself -- TWO columns in the SAME category (e.g. two columns
both removed in one run) must ALSO get independent change_ids, not
share one just because they're the same kind of change.

Note: int -> bigint is now classified as a SAFE WIDENING (additive,
v10.8) -- it would never appear as a breaking RETYPED category on its
own. To keep the first test genuinely exercising "two breaking
categories in one run", the retype used there is int -> string (unsafe,
cross-family), alongside the column drop -- see test_schema_registry.py
for dedicated coverage of the widening-is-additive behavior itself.

Uses a mocked SparkSession, consistent with the rest of this test
module's style (schema_registry's logic under test is "what SQL gets
issued / what gets raised", not real Spark execution).
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from databricks_poc.utils.schema_registry import SchemaChangeError, diff_and_classify


def test_retype_and_removal_in_same_run_produce_independent_changes():
    """A run detecting BOTH an unsafe retype and a column drop for the
    same table must raise ONE SchemaChangeError carrying TWO
    independent change records -- one per (category, column) pair --
    each with its own change_id, so acknowledging one never touches the
    other."""
    active_schema = StructType([
        StructField("column1", IntegerType()),
        StructField("important_column", StringType()),
    ])
    incoming_schema = StructType([
        StructField("column1", StringType()),  # unsafe retype: int -> string
        # important_column is simply gone: a REMOVED category
    ])

    mock_spark = MagicMock()

    def fake_sql(query, *args, **kwargs):
        result = MagicMock()
        if "SELECT schema_json, column_metadata_json" in query and "table_schema_registry" in query:
            result.collect.return_value = [{
                "schema_json": json.dumps(active_schema.jsonValue()),
                "column_metadata_json": None,
            }]
        elif "SELECT schema_json, change_id" in query:
            # _get_matching_pending_change_id(): no existing pending row
            # for either column yet -- fresh detection.
            result.collect.return_value = []
        else:
            result.collect.return_value = []
        return result

    mock_spark.sql.side_effect = fake_sql

    with pytest.raises(SchemaChangeError) as exc_info:
        diff_and_classify(mock_spark, "AdventureWorksLT", "SalesLT.Address", incoming_schema)

    exc = exc_info.value
    categories = {c["category"] for c in exc.changes}
    assert categories == {"REMOVED", "RETYPED"}

    # Each item has its OWN change_id -- not sharing one.
    change_ids = [c["change_id"] for c in exc.changes]
    assert len(change_ids) == len(set(change_ids)) == 2

    # Each item's details are scoped to itself -- REMOVED's details
    # don't leak a "retyped" entry and vice versa.
    by_category = {c["category"]: c for c in exc.changes}
    assert by_category["REMOVED"]["column"] == "important_column"
    assert by_category["REMOVED"]["details"]["removed"] == ["important_column"]
    assert by_category["REMOVED"]["details"]["retyped"] == []
    assert by_category["RETYPED"]["column"] == "column1"
    assert by_category["RETYPED"]["details"]["retyped"] == [("column1", "int", "string")]
    assert by_category["RETYPED"]["details"]["removed"] == []

    # Severity matches the existing risk model: RETYPED is CRITICAL,
    # REMOVED is WARNING.
    assert by_category["RETYPED"]["severity"] == "CRITICAL"
    assert by_category["REMOVED"]["severity"] == "WARNING"

    # Both change_ids appear in pipeline_log's error_message (str(exc)),
    # so a data engineer sees both without a separate SQL lookup.
    assert by_category["REMOVED"]["change_id"] in str(exc)
    assert by_category["RETYPED"]["change_id"] in str(exc)

    # Two separate INSERTs -- one pending row per column -- were issued.
    sql_calls = [c.args[0] for c in mock_spark.sql.call_args_list]
    insert_calls = [c for c in sql_calls if "INSERT INTO" in c and "'pending'" in c]
    assert len(insert_calls) == 2


def test_two_columns_removed_in_same_run_get_independent_change_ids():
    """NEW (v10.9): reproduces the exact reported scenario -- a source
    manager drops TWO columns in one run: an unwanted temp column and a
    genuinely important column. BOTH fall under category="REMOVED", but
    must NOT share one change_id (that was the v10.8 gap). Each column
    gets its own independent pending row / change_id / alert item, so
    acknowledging the temp column's drop has zero effect on the
    important column's -- separately pending -- drop."""
    active_schema = StructType([
        StructField("temp_col", StringType()),
        StructField("important_column", StringType()),
        StructField("keep_me", IntegerType()),
    ])
    incoming_schema = StructType([
        StructField("keep_me", IntegerType()),
        # Both temp_col and important_column are gone.
    ])

    mock_spark = MagicMock()

    def fake_sql(query, *args, **kwargs):
        result = MagicMock()
        if "SELECT schema_json, column_metadata_json" in query and "table_schema_registry" in query:
            result.collect.return_value = [{
                "schema_json": json.dumps(active_schema.jsonValue()),
                "column_metadata_json": None,
            }]
        elif "SELECT schema_json, change_id" in query:
            result.collect.return_value = []
        else:
            result.collect.return_value = []
        return result

    mock_spark.sql.side_effect = fake_sql

    with pytest.raises(SchemaChangeError) as exc_info:
        diff_and_classify(mock_spark, "AdventureWorksLT", "SalesLT.Address", incoming_schema)

    exc = exc_info.value
    # Both items are category="REMOVED" -- the whole point of this test.
    assert {c["category"] for c in exc.changes} == {"REMOVED"}
    # But they must be scoped to DIFFERENT columns.
    columns = {c["column"] for c in exc.changes}
    assert columns == {"temp_col", "important_column"}

    # And -- the actual fix -- they must have DIFFERENT change_ids.
    change_ids = [c["change_id"] for c in exc.changes]
    assert len(change_ids) == len(set(change_ids)) == 2

    # Each item's details name only ITS OWN column, not both.
    by_column = {c["column"]: c for c in exc.changes}
    assert by_column["temp_col"]["details"]["removed"] == ["temp_col"]
    assert by_column["important_column"]["details"]["removed"] == ["important_column"]

    # Two separate pending rows were inserted, one per column.
    sql_calls = [c.args[0] for c in mock_spark.sql.call_args_list]
    insert_calls = [c for c in sql_calls if "INSERT INTO" in c and "'pending'" in c]
    assert len(insert_calls) == 2