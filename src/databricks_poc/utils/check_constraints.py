"""
utils/check_constraints.py
============================
Value-level "check constraint" / row-level data-quality enforcement (as
opposed to schema-level drift handled by utils/schema_registry.py).
Three constraint types are supported, all driven entirely by config
rows in the control table `datawarehouse_poc.control.ingestion_rules`
(with rule_scope = 'COLUMN') -- nothing is hardcoded in pipeline code:

    ENUM     -- column value must be one of a fixed allowed set
                (e.g. gender IN ('male', 'female', 'other'))
    RANGE    -- column value must fall within [min_value, max_value]
                (e.g. age BETWEEN 18 AND 60)
    NOT_NULL -- column value must not be NULL (e.g. a primary key, or
                any other business-critical column)

CHANGED (NOT_NULL constraint_type): this generalizes what was
previously a hardcoded, merge-key-only not-null check inside
utils/dq_checks.run_dq_checks() into the same opt-in, per-column,
detailed-alert shape as ENUM/RANGE. run_dq_checks() STILL always
silently enforces merge-key-not-null underneath as a structural
safety net -- a NULL merge key would corrupt a MERGE INTO regardless
of DQ policy, so that check cannot be made opt-in. What NOT_NULL here
adds is an EARLIER, OPTIONAL layer: register the merge key (or any
other column you care about) with rule_type='NOT_NULL' to get
it caught by split_check_constraints() first, quarantined with a named
reason, and given its own detailed Teams alert -- exactly like gender/
age -- instead of run_dq_checks()'s generic, undetailed fallback. A
row removed here never reaches run_dq_checks(), so there's no double-
counting; if you don't register a NOT_NULL rule for a column, the
silent structural fallback still protects the MERGE regardless.

CHANGED (v2 -- quarantine-and-continue): this module previously raised
CheckConstraintViolationError and blocked the WHOLE TABLE on any
violation, mirroring schema_registry.py's breaking-change behavior.
That has been replaced with the same row-level quarantine-and-continue
pattern utils/dq_checks.run_dq_checks() already uses for merge_key/
not_null failures:

    * split_check_constraints() partitions the incoming batch into
      (clean_df, violation_df) -- violating ROWS are removed, not the
      whole table. Good rows in the same batch still load this run.
    * violation_df is written to bronze.quarantine by the caller
      (main_pipeline.py), tagged with the exact violated column
      name(s) per row via the reason_column mechanism in
      utils/dq_checks.write_quarantine().
    * Alerts are WARNING severity (matching the existing DQ_QUARANTINE
      alert), not CRITICAL/BREAKING -- the pipeline did not fail.
    * The watermark advances normally past the clean rows, exactly
      like any other DQ_QUARANTINE case -- see main_pipeline.run()'s
      existing "recompute new_wm from clean_df when anything was
      quarantined" logic, which this reuses unchanged.

There is still no pending/acknowledge workflow here (unlike schema
drift): the constraint is your own declared config, not auto-detected
drift. To silence a constraint, deactivate/edit the row in
ingestion_rules directly (UPDATE ... SET is_active = false).

Schema of control.ingestion_rules (rule_scope = 'COLUMN'):

    CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.ingestion_rules (
        source_system   STRING NOT NULL,
        source_table    STRING NOT NULL,
        rule_scope      STRING NOT NULL,  -- 'COLUMN' | 'ROW'
        column_name     STRING,           -- NULL for ROW scope
        rule_type       STRING NOT NULL,  -- 'ENUM'|'RANGE'|'NOT_NULL' (COLUMN) | 'SQL'|'MONGO_JSON' (ROW)
        rule_value      STRING,           -- allowed_values (ENUM) or filter_expr (SQL/MONGO_JSON)
        min_value       DOUBLE,           -- RANGE only
        max_value       DOUBLE,           -- RANGE only
        is_active       BOOLEAN NOT NULL,
        created_at      TIMESTAMP,
        created_by      STRING,
        notes           STRING
    ) USING DELTA
    LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/ingestion_rules';

Null handling: a NULL value never counts as a constraint violation here
-- nullability is already a separate, existing concern handled by
run_dq_checks()'s not_null_columns. This module only judges values that
are actually present.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from databricks_poc.config.config import CONFIG

# Cap on how many example bad values are pulled back into the driver for
# the Teams alert message -- this is a notification detail, not a full
# audit trail (the full failing rows are preserved in bronze.quarantine).
_MAX_SAMPLE_VALUES = 5

_VALID_CONSTRAINT_TYPES = {"ENUM", "RANGE", "NOT_NULL"}

# Name of the transient per-row reason column added to violation_df by
# split_check_constraints(). Prefixed with "_" and namespaced so it
# can't collide with a real source column; stripped back out before the
# row's original data is JSON-serialized into bronze.quarantine (see
# utils/dq_checks.write_quarantine()'s reason_column handling).
VIOLATED_COLUMNS_FIELD = "_cc_violated_columns"


def _load_active_constraints(spark: SparkSession, source_system: str, source_table: str) -> list:
    """Reads the active constraint rows for this (source_system,
    source_table) pair. Returns an empty list (not an error) if the
    control table doesn't exist yet or no constraints are registered --
    check constraints are opt-in per table/column, unlike schema drift
    which always applies."""
    if not spark.catalog.tableExists(CONFIG["ingestion_rules_table"]):
        return []

    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    return spark.sql(
        f"""
        SELECT column_name,
               rule_type AS constraint_type,
               rule_value AS allowed_values,
               min_value,
               max_value
        FROM {CONFIG['ingestion_rules_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND rule_scope = 'COLUMN'
          AND is_active = true
        """
    ).collect()


def _describe_constraint(row) -> str:
    """Human-readable constraint description used in the Teams alert
    body, e.g. 'gender must be one of [male, female, other]',
    'age must be between 18 and 60', or 'CustomerID must not be null'."""
    if row["constraint_type"] == "ENUM":
        return f"{row['column_name']} must be one of [{row['allowed_values']}]"
    if row["constraint_type"] == "RANGE":
        return f"{row['column_name']} must be between {row['min_value']} and {row['max_value']}"
    if row["constraint_type"] == "NOT_NULL":
        return f"{row['column_name']} must not be null"
    return f"{row['column_name']} failed an unrecognized constraint_type"


def _violation_condition(row) -> Column:
    """The boolean Column expression identifying rows that violate a
    single constraint row. Shared by both the per-column count/sample
    pass and the combined row-removal predicate in
    split_check_constraints(), so the two can never disagree about what
    counts as a violation.

    NOTE: ENUM/RANGE never flag NULLs (a NULL value simply isn't
    present to check, and nullability is NOT_NULL's job, not theirs).
    NOT_NULL is naturally the one exception -- a NULL value IS its
    entire reason for existing."""
    col = F.col(row["column_name"])

    if row["constraint_type"] == "ENUM":
        allowed = [v.strip() for v in (row["allowed_values"] or "").split(",") if v.strip()]
        return col.isNotNull() & (~col.isin(allowed))

    if row["constraint_type"] == "RANGE":
        return col.isNotNull() & ((col < row["min_value"]) | (col > row["max_value"]))

    if row["constraint_type"] == "NOT_NULL":
        return col.isNull()

    # Unknown constraint_type: fail open (never matches) rather than
    # raise -- a typo'd config row shouldn't affect every table's run.
    return F.lit(False)


def split_check_constraints(
    spark: SparkSession, df: DataFrame, source_system: str, source_table: str
) -> tuple[DataFrame, DataFrame, list[dict[str, Any]]]:
    """Partitions `df` into (clean_df, violation_df) based on every
    active ENUM/RANGE/NOT_NULL constraint registered for (source_system,
    source_table), and returns a per-column violations summary for
    alerting.

    clean_df   -- rows that pass every active constraint (a row failing
                  ANY constraint is excluded here, even if it also
                  passes others).
    violation_df -- the complement, PLUS one extra STRING column
                  (VIOLATED_COLUMNS_FIELD) holding a comma-separated
                  list of the specific column(s) that row violated --
                  e.g. "gender" or "gender,age" -- for exact quarantine
                  provenance. Always present (NULL-safe) even when
                  empty, so callers don't need to branch on schema.
    violations -- list of dicts, one per AFFECTED COLUMN (not per row),
                  each with constraint_type, description,
                  violation_count, sample_values, severity -- used to
                  build one Teams alert per column.

    No-op (clean_df == df, violation_df empty, violations == []) if no
    active constraints are registered for this table, or if every
    registered column is absent from this batch (e.g. already dropped
    upstream by a breaking schema change -- schema_registry.py owns
    reporting that separately)."""
    constraints = _load_active_constraints(spark, source_system, source_table)

    empty_violation_df = df.limit(0).withColumn(VIOLATED_COLUMNS_FIELD, F.lit(None).cast("string"))
    if not constraints:
        return df, empty_violation_df, []

    violations: list[dict[str, Any]] = []
    combined_bad: Column = F.lit(False)
    per_column_reason_exprs: list[Column] = []

    for row in constraints:
        if row["constraint_type"] not in _VALID_CONSTRAINT_TYPES:
            continue
        col_name = row["column_name"]
        if col_name not in df.columns:
            continue

        cond = _violation_condition(row)
        count = df.filter(cond).count()
        if count == 0:
            continue

        samples = [
            str(r[col_name]) for r in df.filter(cond).select(col_name).limit(_MAX_SAMPLE_VALUES).collect()
        ]
        violations.append(
            {
                "column": col_name,
                "constraint_type": row["constraint_type"],
                "description": _describe_constraint(row),
                "violation_count": count,
                "sample_values": samples,
                "severity": "WARNING",
            }
        )

        combined_bad = combined_bad | cond
        # F.when(cond, name) yields NULL on non-matching rows;
        # concat_ws below skips NULLs, so a row only picks up the
        # column names it actually violated.
        per_column_reason_exprs.append(F.when(cond, F.lit(col_name)))

    if not violations:
        return df, empty_violation_df, []

    clean_df = df.filter(~combined_bad)
    violation_df = df.filter(combined_bad).withColumn(
        VIOLATED_COLUMNS_FIELD, F.concat_ws(",", *per_column_reason_exprs)
    )
    return clean_df, violation_df, violations


def _alert_label(constraint_type: str) -> str:
    """NOT_NULL reads as a data-quality/completeness concern rather
    than a domain-constraint one -- distinct header text makes that
    legible in the Teams summary at a glance, while everything else
    about the alert (alert_type='CHECK_CONSTRAINT' in pipeline_alerts,
    dedup, severity, quarantine mechanics) stays identical across all
    three constraint_types."""
    return "Data Quality Violation" if constraint_type == "NOT_NULL" else "Check Constraint Violation"


def format_check_constraint_notification(
    source_system: str,
    source_table: str,
    violation: dict[str, Any],
    pipeline_status: str,
    batch_id: str | None = None,
) -> str:
    """Shared formatter for check-constraint / DQ Teams alerts.
    Deliberately matches schema_registry.format_schema_notification()'s
    visual shape so alert families read consistently in the same run
    summary:

        [Check Constraint Violation] azuresql.SalesLT.Customer — gender — QUARANTINED
        Constraint: gender must be one of [male, female, other]
        Rows quarantined: 3 (sample values: unknown, M, )
        Pipeline status: continued normally — rows moved to bronze.quarantine (batch_id=...)
        Detected: 2026-09-09 10:15 UTC

        [Data Quality Violation] azuresql.SalesLT.Customer — CustomerID — QUARANTINED
        Constraint: CustomerID must not be null
        Rows quarantined: 2 (column value is NULL)
        Pipeline status: continued normally — rows moved to bronze.quarantine (batch_id=...)
        Detected: 2026-09-09 10:15 UTC
    """
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    header = (
        f"[{_alert_label(violation['constraint_type'])}] {source_system}.{source_table} "
        f"— {violation['column']} — QUARANTINED\n"
    )
    # NOT_NULL's sample_values are trivially all "None" -- printing them
    # adds noise, not information. Every ENUM/RANGE violation has a real
    # value worth showing, so only they get the "(sample values: ...)"
    # suffix.
    if violation["constraint_type"] == "NOT_NULL":
        rows_line = f"Rows quarantined: {violation['violation_count']} (column value is NULL)"
    else:
        samples = ", ".join(violation["sample_values"])
        rows_line = f"Rows quarantined: {violation['violation_count']} (sample values: {samples})"

    status = pipeline_status if not batch_id else f"{pipeline_status} (batch_id={batch_id})"
    body = (
        f"Constraint: {violation['description']}\n"
        f"{rows_line}\n"
        f"Pipeline status: {status}\n"
        f"Detected: {ts}"
    )
    return header + body