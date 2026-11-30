"""
jobs/vacuum_job.py
===================
Closes the gap identified in the Guidebook, Section 17.2: setting
CONFIG["vacuum_retention_hours"] alone does not enforce a 14-day Bronze
recovery window. Two things must actually happen, and this module does
both:

  1. Align Delta's internal file-retention bookkeeping with the 14-day
     intent (Delta's own default is 7 days) via
     ALTER TABLE ... SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = ...).
  2. Actually run VACUUM on a schedule — this does not happen by itself.

Deploy this as its own lightweight Databricks Job (daily, off-peak),
separate from main-pipeline, referencing entry_point "vacuum" in a
second python_wheel_task (see databricks.yml). It iterates every
table_registry row currently marked is_active = true and every
control-plane Delta table.

delta.logRetentionDuration (transaction-log history needed for
DESCRIBE HISTORY / time travel) is intentionally left at its 30-day
default — already comfortably above the 14-day VACUUM target — per the
Guidebook's explicit recommendation not to touch it.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG
from databricks_poc.utils.naming import bronze_table_name  # CHANGED: multi-source naming fix


def _bronze_tables(spark: SparkSession) -> list[str]:
    rows = spark.sql(
        f"""
        SELECT source_system, source_table
        FROM {CONFIG['table_registry_table']}
        WHERE is_active = true
        """
    ).collect()
    # CHANGED (multi-source naming fix): Bronze table names now come from
    # utils.naming.bronze_table_name(), keyed on (source_system,
    # source_table) -- e.g. "AdventureWorksLT__SalesLT__Customer" -- not
    # the old source_table.split(".")[-1] logic, which this job used to
    # duplicate inline and which collides across sources with a
    # same-named table. A table not yet written (no successful run since
    # being registered) will still fail here with a clear "table not
    # found" error, exactly as before — the failure-tracking below
    # surfaces that instead of silently skipping it.
    return [
        bronze_table_name(r["source_system"], r["source_table"]) for r in rows
    ] + [CONFIG["quarantine_table"]]


def _control_tables() -> list[str]:
    return [
        CONFIG["watermark_table"],
        CONFIG["log_table"],
        CONFIG["schema_registry_table"],
        CONFIG["table_registry_table"],
        # batch_log_table REMOVED (post-v10.0 change) — no longer exists.
    ]


def run_vacuum(spark: SparkSession) -> None:
    retention_hours = CONFIG["vacuum_retention_hours"]  # 336h = 14 days

    all_tables = _bronze_tables(spark) + _control_tables()

    failures: list[tuple[str, str]] = []  # CHANGED: track failures instead of only printing them

    for table in all_tables:
        try:
            spark.sql(
                f"""
                ALTER TABLE {table}
                SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval {retention_hours} hours')
                """
            )
            spark.sql(f"VACUUM {table} RETAIN {retention_hours} HOURS")
        except Exception as exc:  # noqa: BLE001
            # One table's VACUUM failure (e.g. table not yet created)
            # should not block the rest of the retention sweep.
            print(f"[vacuum_job] Skipped {table}: {exc}")
            failures.append((table, str(exc)))  # CHANGED: record the failure

    # CHANGED: new block — without this, the job silently exits 0 (SUCCESS)
    # even if every single table failed, which means Databricks Job UI,
    # your retry policy (max_retries in databricks.yml), and anyone
    # monitoring runs would have no way to know the retention sweep
    # actually did nothing.
    if failures:
        summary = "; ".join(f"{t}: {e}" for t, e in failures)
        raise RuntimeError(f"[vacuum_job] {len(failures)} table(s) failed: {summary}")


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    run_vacuum(spark)


if __name__ == "__main__":
    main()