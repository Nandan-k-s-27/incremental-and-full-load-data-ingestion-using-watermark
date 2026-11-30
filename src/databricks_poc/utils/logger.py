"""
utils/logger.py
================
MULTI-SOURCE NAMING FIX (CHANGED): log_run() now accepts and persists
`source_system` alongside `source_table`, so pipeline_log rows (and
anything grouping/reporting off them, e.g. scripts/send_run_summary.py)
can distinguish two different sources that happen to share a
source_table string. control.pipeline_log's DDL gains a
`source_system` column; see sql/migration_add_source_system.sql for
the ALTER TABLE applied to an already-deployed environment.

CHANGED (v10.10): run_id format changed from a dash-separated
timestamp+suffix string (e.g. "20260907-024620-fa90") to a pure
12-digit IST timestamp (e.g. "202609070246", yyyyMMddHHmm -- minute
precision, no collision-safe suffix, see sql/
migration_run_id_bigint_recreate.sql for the accepted trade-off).
pipeline_log.run_id is now BIGINT, not STRING -- log_run() still
receives run_id as a Python str (ADF/Databricks Jobs API job
parameters are always strings regardless of the value's shape), but
now inserts it via CAST(... AS BIGINT) instead of a quoted string
literal, matching the new column type.

log_run() is the single write path into pipeline_log -- main_pipeline.py
calls it exactly once per table, per run, whether that table succeeded
or failed, so pipeline_log is always a complete per-table audit trail
for a given run_id.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG


def log_run(
    spark: SparkSession,
    source_system: str,
    source_table: str,
    load_type: str,
    batch_id: str,
    run_id: str,
    status: str,
    rows_loaded: int,
    error_message: str | None = None,
) -> None:
    """Append one row to control.pipeline_log.

    Parameters mirror the pipeline_log DDL exactly: source_system (NEW),
    source_table, load_type, batch_id, run_id, status, rows_loaded,
    error_message, run_ts (set server-side via current_timestamp()).

    CHANGED (v10.10): run_id is still accepted as a str (see module
    docstring) but is inserted via CAST('...' AS BIGINT) to match the
    pipeline_log.run_id column's new BIGINT type. Uses CAST rather than
    an unquoted numeric literal so a non-numeric run_id (e.g. a stale
    caller still passing the old GUID/dash format) fails loudly with a
    clear cast error instead of being silently misinterpreted.
    """
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_load_type = load_type.replace("'", "''")
    safe_batch_id = batch_id.replace("'", "''")
    safe_run_id = run_id.replace("'", "''")
    safe_status = status.replace("'", "''")
    safe_error = (
        "NULL" if error_message is None else f"'{error_message.replace(chr(39), chr(39) * 2)}'"
    )

    spark.sql(
        f"""
        INSERT INTO {CONFIG['log_table']}
            (source_system, source_table, load_type, batch_id, run_id, status, rows_loaded, error_message, run_ts)
        VALUES (
            '{safe_system}',
            '{safe_table}',
            '{safe_load_type}',
            '{safe_batch_id}',
            CAST('{safe_run_id}' AS BIGINT),
            '{safe_status}',
            {int(rows_loaded)},
            {safe_error},
            current_timestamp()
        )
        """
    )