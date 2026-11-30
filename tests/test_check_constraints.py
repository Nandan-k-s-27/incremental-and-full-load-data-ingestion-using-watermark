from unittest.mock import MagicMock

import pytest

from databricks_poc.utils.check_constraints import (
    VIOLATED_COLUMNS_FIELD,
    _describe_constraint,
    _load_active_constraints,
    format_check_constraint_notification,
    split_check_constraints,
)


def _constraint_row(**kwargs):
    """Build a Row-like object (dict access via __getitem__) matching
    what spark.sql(...).collect() returns for ingestion_rules."""
    row = MagicMock()
    row.__getitem__.side_effect = lambda k: kwargs[k]
    return row


def _patched(mp, rows):
    mp.setattr(
        "databricks_poc.utils.check_constraints._load_active_constraints",
        lambda *_args, **_kwargs: rows,
    )


# ---------------------------------------------------------------------
# ENUM constraint (Scenario 1: gender) — quarantine-and-continue
# ---------------------------------------------------------------------


def test_enum_violation_quarantines_only_bad_rows(spark):
    df = spark.createDataFrame(
        [("male",), ("female",), ("unknown",), ("M",), ("other",)],
        ["gender"],
    )
    row = _constraint_row(
        column_name="gender", constraint_type="ENUM",
        allowed_values="male,female,other", min_value=None, max_value=None,
    )

    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )

    # Good rows survive -- table is NOT blocked.
    assert clean_df.count() == 3
    assert {r["gender"] for r in clean_df.collect()} == {"male", "female", "other"}

    # Bad rows are isolated, each tagged with the violated column name.
    assert violation_df.count() == 2
    assert {r["gender"] for r in violation_df.collect()} == {"unknown", "M"}
    for r in violation_df.collect():
        assert r[VIOLATED_COLUMNS_FIELD] == "gender"

    assert len(violations) == 1
    assert violations[0]["column"] == "gender"
    assert violations[0]["violation_count"] == 2
    assert set(violations[0]["sample_values"]) == {"unknown", "M"}
    assert violations[0]["severity"] == "WARNING"  # not CRITICAL — pipeline doesn't fail


def test_enum_all_values_valid_returns_full_df_unchanged(spark):
    df = spark.createDataFrame([("male",), ("female",), ("other",)], ["gender"])
    row = _constraint_row(
        column_name="gender", constraint_type="ENUM",
        allowed_values="male,female,other", min_value=None, max_value=None,
    )

    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )

    assert clean_df.count() == 3
    assert violation_df.count() == 0
    assert violations == []


def test_enum_null_values_are_not_violations(spark):
    df = spark.createDataFrame([("male",), (None,), ("female",)], ["gender"])
    row = _constraint_row(
        column_name="gender", constraint_type="ENUM",
        allowed_values="male,female,other", min_value=None, max_value=None,
    )

    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )

    # NULL gender is not this module's concern -- it stays in clean_df.
    assert clean_df.count() == 3
    assert violation_df.count() == 0
    assert violations == []


# ---------------------------------------------------------------------
# RANGE constraint (Scenario 2: age between 18 and 60)
# ---------------------------------------------------------------------


def test_range_violation_quarantines_only_bad_rows(spark):
    df = spark.createDataFrame([(25,), (15,), (60,), (65,), (40,)], ["age"])
    row = _constraint_row(
        column_name="age", constraint_type="RANGE",
        allowed_values=None, min_value=18, max_value=60,
    )

    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )

    assert clean_df.count() == 3
    assert {r["age"] for r in clean_df.collect()} == {25, 60, 40}

    assert violation_df.count() == 2
    assert {r["age"] for r in violation_df.collect()} == {15, 65}
    for r in violation_df.collect():
        assert r[VIOLATED_COLUMNS_FIELD] == "age"

    assert violations[0]["violation_count"] == 2
    assert set(violations[0]["sample_values"]) == {"15", "65"}


def test_range_boundary_values_are_valid(spark):
    df = spark.createDataFrame([(18,), (60,), (40,)], ["age"])
    row = _constraint_row(
        column_name="age", constraint_type="RANGE",
        allowed_values=None, min_value=18, max_value=60,
    )

    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )

    # 18 and 60 are inclusive boundaries -- neither is a violation.
    assert clean_df.count() == 3
    assert violation_df.count() == 0


# ---------------------------------------------------------------------
# Multiple constraints on the same row
# ---------------------------------------------------------------------


def test_row_violating_two_columns_is_tagged_with_both(spark):
    df = spark.createDataFrame(
        [("male", 25), ("unknown", 15), ("female", 40)],
        ["gender", "age"],
    )
    gender_row = _constraint_row(
        column_name="gender", constraint_type="ENUM",
        allowed_values="male,female,other", min_value=None, max_value=None,
    )
    age_row = _constraint_row(
        column_name="age", constraint_type="RANGE",
        allowed_values=None, min_value=18, max_value=60,
    )

    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [gender_row, age_row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )

    assert clean_df.count() == 2
    assert violation_df.count() == 1
    bad_row = violation_df.collect()[0]
    assert bad_row["gender"] == "unknown"
    assert bad_row["age"] == 15
    assert bad_row[VIOLATED_COLUMNS_FIELD] == "gender,age"

    assert len(violations) == 2
    assert {v["column"] for v in violations} == {"gender", "age"}
    assert all(v["violation_count"] == 1 for v in violations)


# ---------------------------------------------------------------------
# No-op paths
# ---------------------------------------------------------------------


def test_no_constraints_registered_is_a_noop(spark):
    df = spark.createDataFrame([("male",)], ["gender"])
    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )
    assert clean_df.count() == 1
    assert violation_df.count() == 0
    assert violations == []
    # empty violation_df still exposes the reason column so callers
    # don't need to branch on schema.
    assert VIOLATED_COLUMNS_FIELD in violation_df.columns


def test_constrained_column_missing_from_batch_is_skipped(spark):
    df = spark.createDataFrame([("Alice",)], ["Name"])
    row = _constraint_row(
        column_name="gender", constraint_type="ENUM",
        allowed_values="male,female,other", min_value=None, max_value=None,
    )
    with pytest.MonkeyPatch.context() as mp:
        _patched(mp, [row])
        clean_df, violation_df, violations = split_check_constraints(
            MagicMock(), df, "azuresql", "SalesLT.Customer"
        )
    # 'gender' isn't in this batch (e.g. already dropped upstream) --
    # nothing to check; schema_registry.py owns reporting that.
    assert clean_df.count() == 1
    assert violation_df.count() == 0
    assert violations == []


def test_load_active_constraints_returns_empty_when_table_missing():
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = False
    result = _load_active_constraints(fake_spark, "azuresql", "SalesLT.Customer")
    assert result == []
    fake_spark.sql.assert_not_called()


def test_load_active_constraints_queries_ingestion_rules_with_column_scope():
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = []

    _load_active_constraints(fake_spark, "azuresql", "SalesLT.Customer")

    fake_spark.catalog.tableExists.assert_called_once_with("datawarehouse_poc.control.ingestion_rules")
    issued_sql = fake_spark.sql.call_args[0][0]
    assert "datawarehouse_poc.control.ingestion_rules" in issued_sql
    assert "rule_type AS constraint_type" in issued_sql
    assert "rule_value AS allowed_values" in issued_sql
    assert "rule_scope = 'COLUMN'" in issued_sql
    assert "is_active = true" in issued_sql


# ---------------------------------------------------------------------
# Formatting
# ---------------------------------------------------------------------


def test_describe_constraint_enum():
    row = _constraint_row(
        column_name="gender", constraint_type="ENUM", allowed_values="male,female,other",
        min_value=None, max_value=None,
    )
    assert _describe_constraint(row) == "gender must be one of [male,female,other]"


def test_describe_constraint_range():
    row = _constraint_row(
        column_name="age", constraint_type="RANGE", allowed_values=None, min_value=18, max_value=60,
    )
    assert _describe_constraint(row) == "age must be between 18 and 60"


def test_format_check_constraint_notification_shape():
    violation = {
        "column": "gender",
        "constraint_type": "ENUM",
        "description": "gender must be one of [male, female, other]",
        "violation_count": 3,
        "sample_values": ["unknown", "M", ""],
        "severity": "WARNING",
    }
    message = format_check_constraint_notification(
        "azuresql",
        "SalesLT.Customer",
        violation,
        "continued normally — rows moved to bronze.quarantine",
        batch_id="batch-123",
    )
    assert message.startswith(
        "[Check Constraint Violation] azuresql.SalesLT.Customer — gender — QUARANTINED"
    )
    assert "Constraint: gender must be one of [male, female, other]" in message
    assert "Rows quarantined: 3 (sample values: unknown, M, )" in message
    assert "continued normally — rows moved to bronze.quarantine (batch_id=batch-123)" in message
    assert "Detected:" in message