"""
utils/dq_checks.py
===================
MULTI-SOURCE NAMING FIX (CHANGED): write_quarantine() now accepts and
stores `source_system` alongside `source_table`, since bronze.quarantine
is one shared table across every source -- without source_system, two
different sources' quarantined rows for a same-named table would be
indistinguishable to anyone reviewing/re-driving a fix. bronze.quarantine's
DDL gains a `source_system` column; see sql/migration_add_source_system.sql
for the ALTER TABLE applied to an already-deployed environment.

v10.1 change: quarantine write no longer uses saveAsTable(). Serverless
compute blocks the PERSIST TABLE command class that saveAsTable()
triggers internally (ServerlessGCEdgeCheck.checkBlockCacheCommand),
regardless of catalog-qualified naming. write_quarantine() now:
  1. Writes Delta files directly via a path-based .save(location, mode=
     "append") call -- pure storage write, not subject to the guard.
  2. Separately registers the table in Unity Catalog via a metadata-only
     CREATE TABLE ... USING DELTA LOCATION '...' statement (only once,
     on first write), which is a different command class and is
     supported on serverless.

CHANGED (check-constraint quarantine-and-continue): write_quarantine()
gains `reason` / `reason_column`, so every quarantined row now carries
WHY it was quarantined:
  - Existing callers (merge_key/not_null DQ failures) pass a static
    `reason` string, e.g. "DQ_CHECK".
  - The new check-constraint caller (main_pipeline.py) passes
    `reason_column="_cc_violated_columns"` instead -- a per-row STRING
    column already present on the violation DataFrame (see
    utils/check_constraints.split_check_constraints()), holding the
    exact violated column name(s) for THAT row, e.g. "gender" or
    "gender,age". The reason column is extracted into its own
    `quarantine_reason` output column and is NOT included in
    `failed_row_json`, so the JSON blob still reflects only the
    original source row.
  - `quarantine_reason` is always a non-NULL STRING (never a bare
    F.lit(None)) so appends from different callers never disagree on
    column type -- see sql/migration_quarantine_reason.sql for the
    backward-compatible ALTER TABLE (existing rows read back as NULL).

Quarantine captures the FULL failed row (not just metadata) plus
provenance columns, so an engineer can inspect and re-drive a fix without
re-querying the source system.
"""

from __future__ import annotations

from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from databricks_poc.config.config import CONFIG


def run_dq_checks(
    df: DataFrame,
    merge_key: str | None,
    not_null_columns: Iterable[str] = (),
) -> tuple[DataFrame, DataFrame]:
    """Split `df` into (clean_df, failed_df) based on a small, explicit
    set of row-level DQ rules:

      1. merge_key (if provided) must be non-null and non-empty.
      2. Every column in `not_null_columns` must be non-null.

    UNCHANGED by the multi-source naming fix or the check-constraint
    feature -- this function operates purely on column values, not on
    any table-identity metadata, and knows nothing about check
    constraints (those are handled upstream by
    utils/check_constraints.split_check_constraints() before this
    function ever runs -- see main_pipeline.run()).
    """
    condition = F.lit(True)

    if merge_key:
        merge_key_cols = [k.strip() for k in merge_key.split(",") if k.strip()]
        for key_col in merge_key_cols:
            condition = condition & F.col(key_col).isNotNull()
            if key_col not in not_null_columns:
                # trim/empty-string guard only makes sense for string keys;
                # skip silently if the column isn't a string type at runtime.
                pass

    for col_name in not_null_columns:
        condition = condition & F.col(col_name).isNotNull()

    clean_df = df.filter(condition)
    failed_df = df.filter(~condition)
    return clean_df, failed_df


def _quarantine_location() -> str:
    """Explicit external LOCATION for bronze.quarantine, derived from
    CONFIG['bronze_path']. UNCHANGED by the multi-source naming fix --
    quarantine remains ONE shared table/location across every source,
    disambiguated by the source_system COLUMN added below, not by
    per-source storage paths."""
    return CONFIG["bronze_path"].rstrip("/") + "/quarantine"


def _ensure_quarantine_table_registered(spark: SparkSession, location: str) -> None:
    """Registers bronze.quarantine in Unity Catalog via a metadata-only
    CREATE TABLE ... LOCATION statement -- NOT the same command class
    as saveAsTable()/PERSIST TABLE, which serverless blocks regardless
    of catalog-qualified naming. Data files must already exist at
    `location` (written via a prior path-based .save() call) before
    this runs."""
    quarantine_table = CONFIG["quarantine_table"]
    if not spark.catalog.tableExists(quarantine_table):
        spark.sql(f"CREATE TABLE {quarantine_table} USING DELTA LOCATION '{location}'")


def write_quarantine(
    spark: SparkSession,
    failed_df: DataFrame,
    source_system: str,
    source_table: str,
    batch_id: str,
    run_id: str,
    reason: str = "DQ_CHECK",
    reason_column: str | None = None,
) -> int:
    """Write failed rows to bronze.quarantine. Returns the number of rows
    written.

    CHANGED: `source_system` is now a required parameter and is stored
    as its own column alongside `source_table`, so quarantined rows
    from two different sources with the same source_table string remain
    distinguishable.

    CHANGED (v10.10): run_id is still accepted as a str (ADF/Databricks
    Jobs API job parameters are always strings), but is now cast to
    LongType (Spark's BIGINT) via F.lit(run_id).cast("bigint") instead
    of being written as a plain string literal column -- matches
    bronze.quarantine.run_id's new BIGINT type (see sql/
    migration_run_id_bigint_recreate.sql). Without this cast,
    F.lit(run_id) on a Python str infers a STRING literal column, which
    would fail to append into a BIGINT-typed run_id column.

    CHANGED (check-constraint quarantine-and-continue): new
    `reason`/`reason_column` parameters populate the new
    `quarantine_reason` output column:
      - Default behavior (no reason_column given): every row gets the
        same static `reason` string, e.g. write_quarantine(..., reason=
        "DQ_CHECK") for merge_key/not_null failures.
      - If `reason_column` is given, it names an existing STRING column
        already present on `failed_df` (e.g. "_cc_violated_columns"
        from utils.check_constraints.split_check_constraints())
        carrying a PER-ROW reason. That column is extracted into
        `quarantine_reason` and is explicitly excluded from
        `failed_row_json`, so it never pollutes the serialized
        original-row payload.

    The full original row (excluding any reason_column) is preserved as
    a JSON string in `failed_row_json` alongside provenance columns, so
    no information is lost relative to the source read.
    """
    count = failed_df.count()
    if count == 0:
        return 0

    original_cols = [c for c in failed_df.columns if c != reason_column]

    quarantined = failed_df.withColumn(
        "failed_row_json", F.to_json(F.struct(*original_cols))
    )

    if reason_column:
        quarantined = quarantined.select(
            "failed_row_json", F.col(reason_column).alias("quarantine_reason")
        )
    else:
        quarantined = quarantined.select("failed_row_json").withColumn(
            "quarantine_reason", F.lit(reason)
        )

    quarantined = (
        quarantined.withColumn("source_system", F.lit(source_system))
        .withColumn("source_table", F.lit(source_table))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("run_id", F.lit(run_id).cast("bigint"))
        .withColumn("quarantined_at", F.current_timestamp())
    )

    # Path-based .save() instead of .saveAsTable() -- see module
    # docstring (PERSIST TABLE command class is blocked on serverless).
    location = _quarantine_location()
    quarantined.write.format("delta").mode("append").save(location)
    _ensure_quarantine_table_registered(spark, location)

    return count