"""
utils/watermark.py
===================
MULTI-SOURCE NAMING FIX (CHANGED): get_watermark() / update_watermark()
now key on the (source_system, source_table) PAIR, not source_table
alone. Before this change, two different source systems that happened
to have a same-named table (e.g. two sources both with a "Customer"
table) would silently share one watermark row -- reading/advancing the
wrong table's high-water mark. control.watermark's DDL gains a
`source_system` column to make this composite key possible; see
sql/migration_add_source_system.sql for the ALTER TABLE + backfill
applied to an already-deployed environment.

Schema of control.watermark (v-multi-source):

    CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.watermark (
        source_system   STRING NOT NULL,   -- NEW: disambiguates source_table
        source_table    STRING NOT NULL,
        last_watermark  STRING,          -- the actual high-water value used
                                         -- as the filter literal on the
                                         -- next incremental read
        updated_at    TIMESTAMP,        -- when this row was last written
        updated_by    STRING            -- 'incremental' | 'full'
    ) USING DELTA
    LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/watermark';

Column naming is deliberately unambiguous: `last_watermark` is the value
consumed by _safe_watermark_literal() / the next query; `updated_at` is
purely an audit timestamp. (This project has previously flagged column
naming inversions as a bug class to guard against -- get_watermark() below
always reads from `last_watermark`, never from `updated_at`.)

Behavioral contract (unchanged from prior versions, now scoped per
source_system as well as source_table):
  - get_watermark() returns a sentinel low value ("1900-01-01T00:00:00")
    for a table with no prior watermark row, so the very first
    incremental run for a newly-registered table pulls its full history.
  - update_watermark() is called for BOTH incremental and full loads
    (full loads reset the watermark to the max value observed in that
    full read).
  - update_watermark() must only be called with the max watermark value
    among rows that passed DQ and were written to Bronze -- never advance
    past a DQ-quarantined row, or a later-fixed source row with the same
    timestamp will not be re-ingested on the next run.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG

_NO_PRIOR_WATERMARK_SENTINEL = "1900-01-01T00:00:00"


def get_watermark(spark: SparkSession, source_system: str, source_table: str) -> str:
    """Return the stored high-water value for the (source_system,
    source_table) pair, or a safe low-sentinel if no watermark row
    exists yet.

    CHANGED: `source_system` is now a required parameter and part of
    the lookup key -- see module docstring.
    """
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    df = spark.sql(
        f"""
        SELECT last_watermark
        FROM {CONFIG['watermark_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
        """
    )
    row = df.collect()
    if not row or row[0]["last_watermark"] is None:
        return _NO_PRIOR_WATERMARK_SENTINEL
    return str(row[0]["last_watermark"])


def update_watermark(
    spark: SparkSession,
    source_system: str,
    source_table: str,
    new_watermark,
    load_type: str,
) -> None:
    """Upsert the watermark row for the (source_system, source_table)
    pair.

    Called after a successful write to Bronze for BOTH incremental and
    full loads. `new_watermark` must be the max value observed among rows
    that actually passed DQ and were committed -- see module docstring.

    CHANGED: `source_system` is now a required parameter, included in
    both the MERGE's join condition and the inserted/updated row.
    """
    if new_watermark is None:
        # Empty read (no new/changed rows) -- leave the existing watermark
        # untouched rather than overwriting it with NULL.
        return

    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_wm = str(new_watermark).replace("'", "''")
    safe_load_type = load_type.replace("'", "''")

    spark.sql(
        f"""
        MERGE INTO {CONFIG['watermark_table']} AS tgt
        USING (
            SELECT
                '{safe_system}'    AS source_system,
                '{safe_table}'     AS source_table,
                '{safe_wm}'        AS last_watermark,
                current_timestamp() AS updated_at,
                '{safe_load_type}'  AS updated_by
        ) AS src
        ON tgt.source_system = src.source_system
           AND tgt.source_table = src.source_table
        WHEN MATCHED THEN UPDATE SET
            tgt.last_watermark = src.last_watermark,
            tgt.updated_at     = src.updated_at,
            tgt.updated_by     = src.updated_by
        WHEN NOT MATCHED THEN INSERT (source_system, source_table, last_watermark, updated_at, updated_by)
            VALUES (src.source_system, src.source_table, src.last_watermark, src.updated_at, src.updated_by)
        """
    )
