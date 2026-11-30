"""
pipelines/main_pipeline.py
===========================
MULTI-SOURCE NAMING FIX (CHANGED): Bronze table names and ADLS
locations are no longer derived from `source_table.split(".")[-1]`
alone (e.g. "SalesLT.Customer" -> "Customer"). Two different source
systems with a same-named table used to silently collide into the same
Bronze external table/folder. Naming is now delegated to
utils/naming.py's bronze_table_name()/bronze_location(), which key on
the (source_system, source_table) pair -- see that module's docstring
for the full convention. The same source_system value is now also
threaded through batch_id generation, watermark lookups, schema-drift
classification, quarantine writes, alert recording, and pipeline_log --
every place that previously keyed on source_table alone.

v10.3 (CHANGED): additive schema-drift notifications now actually fire.

Root cause of the gap: ingest_incremental()/ingest_full() called
diff_and_classify() but discarded its return value entirely. The
'breaking' case still notified correctly because it raises
SchemaChangeError, which run()'s except block already caught and
passed to _notify(). The 'additive' case has no equivalent control-flow
signal -- it returns normally -- so nothing ever told main_pipeline.py
a notification was needed.

Fix: ingest_incremental()/ingest_full() now return a 3rd value,
`schema_change = (change_type, details)`, which run() unpacks and
checks. Both the additive and breaking paths now build their webhook
message with the same shared formatter,
schema_registry.format_schema_notification(), so the two notification
types are visually consistent:

    [Schema Drift] AdventureWorksLT.SalesLT.ProductCategory — ADDITIVE
    Added: TestDriftColumn
    Pipeline status: continued normally (non-blocking)
    Detected: 2026-08-13 05:19 UTC

    [Schema Drift] AdventureWorksLT.SalesLT.ProductCategory — BREAKING
    Removed: TestDriftColumn
    Pipeline status: FAILED — table skipped this run
    Detected: 2026-08-13 06:02 UTC

CHANGED (check-constraint feature, v2 -- quarantine-and-continue): a
validation step runs right after ingest, alongside (but independent
of) schema-drift handling -- utils/check_constraints.
split_check_constraints() enforces per-column ENUM/RANGE domain rules
registered in datawarehouse_poc.control.ingestion_rules with
rule_scope = 'COLUMN' (e.g. gender IN ('male','female','other'), age BETWEEN 18 AND 60).

This is now ROW-LEVEL quarantine-and-continue, matching
run_dq_checks()'s existing merge_key/not_null behavior -- NOT a
table-blocking condition (that was v1's design; superseded per
project decision, see conversation history). Concretely:

  - Only the VIOLATING ROWS are removed from this run's Bronze write --
    every other row in the same batch still loads normally.
  - Violating rows are appended to bronze.quarantine (same table
    run_dq_checks() failures already use), tagged via the new
    `quarantine_reason` column with the EXACT column(s) that row
    violated (e.g. "gender" or "gender,age" if a row fails both).
  - One Teams alert per affected column is still recorded, but at
    WARNING severity (matching the existing DQ_QUARANTINE alert), not
    CRITICAL/BREAKING -- the pipeline did not fail:

    [Check Constraint Violation] azuresql.SalesLT.Customer — gender — QUARANTINED
    Constraint: gender must be one of [male, female, other]
    Rows quarantined: 3 (sample values: unknown, M, )
    Pipeline status: continued normally — rows moved to bronze.quarantine (batch_id=...)
    Detected: 2026-09-09 10:15 UTC

  - The watermark advances normally past the clean rows -- reuses the
    exact "recompute new_wm from clean_df when anything was
    quarantined" logic already in place for DQ_CHECK quarantines, just
    driven by a combined quarantine count now.

There is still no pending/acknowledge workflow for this (unlike schema
drift): the constraint is your own declared config, not auto-detected
drift. To silence it, deactivate/edit the row in
ingestion_rules directly. See utils/check_constraints.py's
module docstring for the full rationale.

v10.1: Bronze writes no longer use saveAsTable(). Serverless compute
blocks the PERSIST TABLE command class that saveAsTable() triggers
internally (ServerlessGCEdgeCheck.checkBlockCacheCommand), regardless of
whether an explicit LOCATION/path option is supplied. Both the full-load
and incremental-first-load writers now:
  1. Write Delta files directly via a path-based .save(location) call
     (pure storage write, no catalog interaction, not subject to the
     PERSIST TABLE guard).
  2. Separately register the table in Unity Catalog via a metadata-only
     CREATE TABLE ... USING DELTA LOCATION '...' statement, which is a
     different command class and is supported on serverless.

v10.0: main() accepts an additional run_id job parameter (Item 1) and
threads it into log_run(). run()'s five-step sequence is otherwise
unchanged: ingest -> DQ -> write -> update_watermark -> log_run.

MULTI-SOURCE: main() also accepts a source_system job parameter. run()
resolves it to a source_registry row once, via
reader_factory.get_source_row(), and passes that row through to
ingest_incremental()/ingest_full(), which use it (via
reader_factory.get_reader()) to connect to the correct source instead
of the single-source CONFIG keys. Nothing else in the five-step
sequence changes.

This module is packaged as a Databricks Asset Bundle python_wheel_task
(entry_point "main", see databricks.yml) — the production execution
path. notebooks/run_pipeline.py is a thin wrapper around this same
module for interactive/ad-hoc runs (Guidebook Section 17.1).

Bronze write semantics:
  - incremental: watermark-filtered read -> DQ split -> MERGE upsert into
    Bronze on merge_key. ingestion_date is set only on INSERT (immutable
    partition column); pipeline_run_date and batch_id are refreshed on
    every touched row (INSERT or UPDATE).
  - full: full table read -> DQ split -> Bronze Delta overwrite (Guidebook
    17.2: overwrite-with-time-boxed-recovery via Delta time travel, 14-day
    window = CONFIG["vacuum_retention_hours"]) -> watermark reset to the
    max value observed in this run.
  - failed rows never enter Bronze: they are routed to bronze.quarantine
    (utils/dq_checks.write_quarantine) and are excluded from the
    watermark value passed to update_watermark(), so a fixed source row
    with the same timestamp is re-ingested on the next run rather than
    silently skipped. This applies uniformly to BOTH merge_key/not_null
    DQ failures AND check-constraint violations (v2) -- both are
    row-level, both are quarantined, both are excluded from the
    watermark the same way.
  - check-constraint violations (utils.check_constraints.
    split_check_constraints) are applied BEFORE run_dq_checks(), so a
    row failing both a check constraint and a DQ rule is only counted/
    quarantined once (it's already removed from the DataFrame handed
    to run_dq_checks()).
"""

from __future__ import annotations

import argparse
import sys
import traceback
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from databricks_poc.config.config import CONFIG
from databricks_poc.config.auth import get_webhook_url, get_secret
from databricks_poc.ingestion.ingest_incremental import ingest_incremental
from databricks_poc.ingestion.ingest_full import ingest_full
from databricks_poc.ingestion.reader_factory import get_source_row  # multi-source lookup
from databricks_poc.utils.batch_id import generate_batch_id
from databricks_poc.utils.check_constraints import (  # check-constraint feature (v2: quarantine-and-continue)
    format_check_constraint_notification,
    split_check_constraints,
)
from databricks_poc.utils.dq_checks import run_dq_checks, write_quarantine
from databricks_poc.utils.logger import log_run
from databricks_poc.utils.naming import bronze_location, bronze_table_name  # CHANGED: multi-source naming fix
from databricks_poc.utils.schema_registry import (
    SchemaChangeError,
    format_schema_notification,
)
from databricks_poc.utils.watermark import update_watermark


def _notify(spark: SparkSession, message: str) -> None:
    """Best-effort webhook notification. Never raises — a notification
    failure must not fail the pipeline itself.

    Kept for now as the mechanism the end-of-run summary step
    (scripts/send_run_summary.py) uses to send the single consolidated
    Teams message. Individual table runs no longer call this directly
    -- see _record_alert() below."""
    try:
        import json
        import urllib.request

        url = get_webhook_url(spark)
        payload = json.dumps({"text": message}).encode("utf-8")
        req = urllib.request.Request(
            url, data=payload, headers={"Content-Type": "application/json"}
        )
        urllib.request.urlopen(req, timeout=10)  # noqa: S310
    except Exception:  # pragma: no cover - notification is best-effort
        pass


def _record_alert(
    spark: SparkSession,
    run_id: str,
    source_system: str,
    source_table: str,
    severity: str,
    alert_type: str,
    message: str,
    change_id: str | None = None,
) -> None:
    """Writes one row to control.pipeline_alerts instead of sending a
    webhook right away. A separate end-of-run step
    (scripts/send_run_summary.py), triggered once after every active
    table for a run_id has logged a result, queries this table by
    run_id and sends ONE consolidated Teams message for the whole run.

    CHANGED (multi-source naming fix): `source_system` is now recorded
    alongside `source_table` so two sources' alerts for a same-named
    table aren't ambiguous in the Teams summary or when deduping in
    send_run_summary.py.

    CHANGED (v10.9.1): also records `change_id` (NULL for alert types
    that aren't tied to one specific table_schema_registry row).
    Confirmed as a required fix, not a nice-to-have: send_run_summary.
    py's dedup collapses to the latest alert per (source_system,
    source_table, alert_type), which used to be correct (collapsing
    retry-duplicated alerts for the SAME issue) but silently discarded
    a genuinely SEPARATE alert once v10.8/v10.9 made it possible for
    one table to raise multiple independent SCHEMA_DRIFT alerts (one
    per affected column) in a single run, all sharing alert_type. Every
    caller that has a change_id (the v10.9 per-column breaking path)
    must now pass it through so dedup can tell them apart.

    CHANGED (check-constraint feature): `alert_type` now also accepts
    'CHECK_CONSTRAINT' -- a new, independent value alongside the
    existing 'SCHEMA_DRIFT' | 'DQ_QUARANTINE' | 'FAILURE'. No schema
    change needed here: alert_type/severity are free-text STRING
    columns in pipeline_alerts, and send_run_summary.py already groups
    generically by alert_type, so a new value requires no further code
    changes to be surfaced in the run summary.

    CHANGED (v10.10): run_id is now inserted via CAST(... AS BIGINT) to
    match pipeline_alerts.run_id's new BIGINT type (see sql/
    migration_run_id_bigint_recreate.sql) -- the parameter itself stays
    a Python str (ADF/Databricks Jobs API job parameters are always
    strings), only the SQL literal changes.

    Best-effort like _notify(): a failure to record an alert must not
    fail the pipeline itself -- the ingestion outcome (pipeline_log,
    schema_registry, Bronze write) is authoritative regardless of
    whether the alert row made it in."""
    try:
        safe_run_id = run_id.replace("'", "''")
        safe_system = source_system.replace("'", "''")
        safe_table = source_table.replace("'", "''")
        safe_severity = severity.replace("'", "''")
        safe_alert_type = alert_type.replace("'", "''")
        safe_message = message.replace("'", "''")
        change_id_sql = f"'{change_id.replace(chr(39), chr(39)*2)}'" if change_id else "NULL"
        spark.sql(
            f"""
            INSERT INTO {CONFIG['pipeline_alerts_table']}
                (run_id, source_system, source_table, severity, alert_type, message, change_id, created_at, sent)
            VALUES (
                CAST('{safe_run_id}' AS BIGINT),
                '{safe_system}',
                '{safe_table}',
                '{safe_severity}',
                '{safe_alert_type}',
                '{safe_message}',
                {change_id_sql},
                current_timestamp(),
                false
            )
            """
        )
    except Exception:  # pragma: no cover - alert recording is best-effort
        pass


def _maybe_trigger_summary(
    spark: SparkSession, run_id: str, active_table_count: int
) -> None:
    """Event-driven replacement for the old polling/child-pipeline
    design: each table's own job checks, right after logging its own
    result, whether every active table for this run_id has now logged a
    result. If so, THIS table's job is the one that triggers
    run-summary directly via the Jobs API -- no ADF polling, no
    Until activity, no child pipeline.

    Runs on Sequential ForEach (confirmed no concurrent table jobs for
    the same run_id), so the classic check-then-act race between two
    tables both seeing "count == target" at once cannot occur here --
    this function deliberately has no atomic claim/lock, since one
    isn't needed under Sequential execution. If ForEach is ever
    switched to parallel/batched, revisit this (occasional duplicate
    summary sends would result -- acceptable per project decision, but
    worth knowing).

    Best-effort: any failure here must not fail the table's own
    pipeline run, which has already succeeded/failed and logged by
    this point.

    CHANGED (v10.10): run_id is compared via CAST(... AS BIGINT) to
    match pipeline_log.run_id's new BIGINT type (see sql/
    migration_run_id_bigint_recreate.sql)."""
    try:
        safe_run_id = run_id.replace("'", "''")
        completed = spark.sql(
            f"""
            SELECT COUNT(DISTINCT source_system, source_table) AS n
            FROM {CONFIG['log_table']}
            WHERE run_id = CAST('{safe_run_id}' AS BIGINT)
            """
        ).collect()[0]["n"]

        if completed < active_table_count:
            return  # not last -- nothing to do

        import json
        import urllib.request

        pat = get_secret(spark, CONFIG["databricks_pat_secret_key"])
        url = f"https://{CONFIG['databricks_host']}/api/2.1/jobs/run-now"
        payload = json.dumps(
            {
                "job_id": CONFIG["run_summary_job_id"],
                "job_parameters": {"run_id": run_id},
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {pat}",
            },
        )
        urllib.request.urlopen(req, timeout=10)  # noqa: S310

    except Exception as exc:  # noqa: BLE001
        # TEMPORARY DEBUG: expose the actual Databricks API error.
        import urllib.error

        detail = str(exc)

        if isinstance(exc, urllib.error.HTTPError):
            try:
                detail = (
                    f"{exc}: "
                    f"{exc.read().decode('utf-8', errors='replace')}"
                )
            except Exception:
                pass

        print(
            f"[SUMMARY_TRIGGER] "
            f"Failed to trigger run-summary: {detail}"
        )


def _ensure_bronze_table_registered(spark: SparkSession, bronze_table: str, location: str) -> None:
    """Registers the external table in Unity Catalog via a metadata-only
    CREATE TABLE ... LOCATION statement. This is NOT the same command
    class as saveAsTable()/PERSIST TABLE, which serverless blocks
    (ServerlessGCEdgeCheck.checkBlockCacheCommand) regardless of whether
    a LOCATION/path option is supplied to saveAsTable(). Data files must
    already exist at `location` (written via a prior path-based .save()
    call) before this runs."""
    if not spark.catalog.tableExists(bronze_table):
        spark.sql(f"CREATE TABLE {bronze_table} USING DELTA LOCATION '{location}'")


def _write_bronze_incremental(
    spark: SparkSession,
    clean_df,
    source_system: str,
    source_table: str,
    merge_key: str,
    batch_id: str,
) -> None:
    # CHANGED (multi-source naming fix): bronze_table/location now come
    # from utils.naming, keyed on (source_system, source_table) instead
    # of source_table.split(".")[-1] alone.
    bronze_table = bronze_table_name(source_system, source_table)

    # CHANGED: metadata column names come from CONFIG (_batch_id_ etc.)
    # so a source column named batch_id is no longer overwritten.
    staged = (
        clean_df.withColumn(CONFIG["col_ingestion_date"], F.current_date())
        .withColumn(CONFIG["col_pipeline_run_date"], F.current_date())
        .withColumn(CONFIG["col_batch_id"], F.lit(batch_id))
    )

    # First-load branch: if this is the first time this table is ever
    # loaded (e.g. a new table added to table_registry with
    # load_type='incremental' and no prior full load), the table won't
    # exist yet and MERGE INTO would fail. Create it explicitly as an
    # external table with LOCATION (no managed tables), partitioned the
    # same way _write_bronze_full does, then return early since the
    # staged data IS the initial load.
    if not spark.catalog.tableExists(bronze_table):
        location = bronze_location(source_system, source_table)
        # Path-based .save() instead of .saveAsTable(). saveAsTable()'s
        # PERSIST TABLE command class is blocked on serverless regardless
        # of the LOCATION/path option — see module docstring. Data write
        # and catalog registration are two separate steps.
        (
            staged.write.format("delta")
            .partitionBy(CONFIG["bronze_partition_column"])
            .save(location)
        )
        _ensure_bronze_table_registered(spark, bronze_table, location)
        return

    staged.createOrReplaceTempView("_stage_incremental")

    # merge_key may be a single column ("CustomerID") or a comma-separated
    # composite key ("CustomerID,AddressID") for tables whose natural key
    # spans multiple columns (e.g. SalesLT.CustomerAddress).
    merge_key_cols = [k.strip() for k in merge_key.split(",") if k.strip()]
    non_key_cols = [c for c in staged.columns if c not in merge_key_cols]
    on_clause = " AND ".join(f"tgt.{k} = src.{k}" for k in merge_key_cols)

    # spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", ...)
    # is BLOCKED on serverless (CONFIG_NOT_AVAILABLE.SERVERLESS_DELTA_SCHEMA_AUTO_MERGE_ENABLED)
    # -- session-level Delta confs aren't exposed on serverless compute, same
    # family of restriction as .cache()/PERSIST TABLE elsewhere in this project.
    # The serverless-safe equivalent for MERGE specifically is the Delta merge
    # builder's .withSchemaEvolution() -- a per-statement flag, not a session
    # conf -- which requires switching from a raw MERGE SQL string to the
    # DeltaTable Python API.
    update_set_map = {
        c: f"src.{c}" for c in non_key_cols if c != CONFIG["col_ingestion_date"]  # CHANGED
    }
    insert_map = {c: f"src.{c}" for c in staged.columns}

    # CHANGED (v10.10.1): imported here, not at module level, so that
    # importing main_pipeline.py for its pure-logic helpers (e.g.
    # _record_alert, _maybe_trigger_summary -- tested directly in
    # tests/test_main_pipeline_run_id_cast.py) doesn't require the
    # `delta` package to be installed. Confirmed as a real CI break:
    # this project's pytest suite is deliberately kept Delta-free (see
    # conftest.py's spark fixture docstring) so it runs without a
    # Databricks runtime, but the old module-level `from delta.tables
    # import DeltaTable` made importing ANYTHING from this module fail
    # with ModuleNotFoundError on a plain GitHub Actions runner. Only
    # this MERGE path actually needs DeltaTable, so only this path pays
    # for the import.
    from delta.tables import DeltaTable

    delta_tgt = DeltaTable.forName(spark, bronze_table)
    (
        delta_tgt.alias("tgt")
        .merge(staged.alias("src"), on_clause)
        .withSchemaEvolution()
        .whenMatchedUpdate(set=update_set_map)
        .whenNotMatchedInsert(values=insert_map)
        .execute()
    )


def _write_bronze_full(
    spark: SparkSession,
    clean_df,
    source_system: str,
    source_table: str,
    batch_id: str,
) -> None:
    # CHANGED (multi-source naming fix): bronze_table/location now come
    # from utils.naming, keyed on (source_system, source_table).
    bronze_table = bronze_table_name(source_system, source_table)
    location = bronze_location(source_system, source_table)

    # Path-based .save() instead of .saveAsTable(). saveAsTable()'s
    # PERSIST TABLE command class is blocked on serverless
    # (ServerlessGCEdgeCheck.checkBlockCacheCommand) regardless of the
    # LOCATION/path option — confirmed via live NOT_SUPPORTED_WITH_SERVERLESS
    # failure even after adding .option("path", location). This writes/
    # overwrites the Delta files directly; catalog registration is a
    # separate, metadata-only step below.
    (
        clean_df.withColumn(CONFIG["col_ingestion_date"], F.current_date())  # CHANGED
        .withColumn(CONFIG["col_pipeline_run_date"], F.current_date())  # CHANGED
        .withColumn(CONFIG["col_batch_id"], F.lit(batch_id))  # CHANGED
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy(CONFIG["bronze_partition_column"])
        .save(location)
    )

    _ensure_bronze_table_registered(spark, bronze_table, location)


def run(
    spark: SparkSession,
    source_table: str,
    load_type: str,
    merge_key: str | None,
    watermark_col: str,
    run_id: str,
    active_table_count: int,
    source_system: str,  # multi-source — identifies which source_registry row to use
) -> None:
    """Execute the five-step pipeline for a single table: ingest -> DQ ->
    write -> update_watermark -> log_run. Never raises past this function
    for a single-table failure — the failure is logged to pipeline_log
    with status FAILED and re-raised only for CI/local-run visibility;
    ADF's ForEach isolation is what actually keeps one table's failure
    from blocking the rest of the run.

    CHANGED (multi-source naming fix): `source_system` -- already a job
    parameter passed in by ADF -- is now threaded through every
    downstream call that used to key on source_table alone: batch_id
    generation, Bronze table/location naming, schema-drift
    classification, quarantine writes, alert recording, watermark
    updates, and pipeline_log.

    CHANGED (check-constraint feature, v2 -- quarantine-and-continue):
    immediately after ingest, and BEFORE run_dq_checks() ever splits
    the DataFrame, the incoming batch is partitioned against any active
    ENUM/RANGE constraints registered for this table (utils.
    check_constraints.split_check_constraints()). Violating ROWS are
    removed and routed to bronze.quarantine -- the table is NOT
    blocked, and one WARNING-severity alert per affected column is
    recorded to pipeline_alerts."""
    batch_id = generate_batch_id(source_system, source_table)
    status = "SUCCESS"
    rows_loaded = 0
    error_message = None

    try:
        # 0. Resolve source connection.
        # Raises ValueError if source_system is unknown/inactive — caught
        # by the except Exception block below like any other failure, so
        # it's logged to pipeline_log and alerted the same way a bad
        # table_registry row would be.
        source_row = get_source_row(spark, source_system)

        # 1. Ingest
        # ingest_incremental()/ingest_full() return 3 values --
        # (dataframe, new_watermark, schema_change) -- and internally
        # resolve source_system from source_row to key their own
        # watermark/schema-registry calls (see those modules).
        if load_type == "incremental":
            df, new_wm, schema_change = ingest_incremental(spark, source_row, source_table, watermark_col)
        elif load_type == "full":
            df, new_wm, schema_change = ingest_full(spark, source_row, source_table, watermark_col)
        else:
            raise ValueError(f"Unknown load_type '{load_type}' for {source_system}.{source_table}")

        # Additive schema drift is recorded, not sent immediately --
        # folded into the end-of-run summary.
        change_type, change_details = schema_change
        if change_type == "additive":
            _record_alert(
                spark,
                run_id,
                source_system,
                source_table,
                severity="INFO",
                alert_type="SCHEMA_DRIFT",
                message=format_schema_notification(
                    source_system,
                    source_table,
                    change_type,
                    change_details,
                    "continued normally (non-blocking)",
                ),
            )

        # 1b. Check constraints — row-level quarantine-and-continue.
        # Violating rows are removed from `df` here and carried forward
        # separately in constraint_violation_df (tagged per-row with
        # the exact violated column(s) via check_constraints.
        # VIOLATED_COLUMNS_FIELD); `constrained_df` (everything else)
        # is what proceeds into run_dq_checks() below, so a row already
        # removed here is never double-counted as a DQ failure too.
        constrained_df, constraint_violation_df, cc_violations = split_check_constraints(
            spark, df, source_system, source_table
        )

        # 2. DQ
        # clean_df.cache() is intentionally not used: DataFrame.cache()
        # triggers a cache-persistence command that serverless compute
        # blocks (ServerlessGCEdgeCheck.checkBlockCacheCommand). clean_df
        # is recomputed from source on each downstream action (count(),
        # write, and the optional max() below) instead of being cached —
        # acceptable for this POC's table sizes; revisit if source read
        # cost becomes significant.
        not_null_cols = [k.strip() for k in merge_key.split(",") if k.strip()] if merge_key else []
        clean_df, dq_failed_df = run_dq_checks(constrained_df, merge_key, not_null_columns=not_null_cols)
        rows_loaded = clean_df.count()

        dq_quarantined_count = write_quarantine(
            spark, dq_failed_df, source_system, source_table, batch_id, run_id, reason="DQ_CHECK"
        )
        if dq_quarantined_count:
            _record_alert(
                spark,
                run_id,
                source_system,
                source_table,
                severity="WARNING",
                alert_type="DQ_QUARANTINE",
                message=(
                    f"{dq_quarantined_count} row(s) quarantined for {source_system}.{source_table} "
                    f"(batch_id={batch_id})."
                ),
            )

        # NEW (check-constraint feature, v2): quarantine constraint
        # violations via the SAME bronze.quarantine table/mechanism,
        # tagged with the exact per-row violated column(s) instead of a
        # static reason string.
        cc_quarantined_count = write_quarantine(
            spark,
            constraint_violation_df,
            source_system,
            source_table,
            batch_id,
            run_id,
            reason_column="_cc_violated_columns",
        )
        for violation in cc_violations:
            _record_alert(
                spark,
                run_id,
                source_system,
                source_table,
                severity=violation["severity"],
                alert_type="CHECK_CONSTRAINT",
                # CHANGED (bugfix): change_id=violation["column"] so
                # send_run_summary.py's dedup -- PARTITION BY
                # (source_system, source_table, alert_type, change_id)
                # -- can tell a "gender" violation apart from an "age"
                # violation in the same run. Without this, both alerts
                # had change_id=NULL and were treated as duplicates of
                # each other, silently dropping all but the latest one
                # from the Teams summary (confirmed: exact same failure
                # mode the v10.9.1 SCHEMA_DRIFT fix already addresses --
                # see send_run_summary.py's dedup docstring).
                change_id=violation["column"],
                message=format_check_constraint_notification(
                    source_system,
                    source_table,
                    violation,
                    "continued normally — rows moved to bronze.quarantine",
                    batch_id=batch_id,
                ),
            )

        quarantined_count = dq_quarantined_count + cc_quarantined_count

        # 3. Write to Bronze
        if rows_loaded > 0:
            if load_type == "incremental":
                _write_bronze_incremental(spark, clean_df, source_system, source_table, merge_key, batch_id)
            else:
                _write_bronze_full(spark, clean_df, source_system, source_table, batch_id)

        # 4. Update watermark
        # IMPORTANT: new_wm from ingest_* reflects the max watermark_col
        # value across ALL rows read (clean + failed). To avoid advancing
        # the watermark past a quarantined row, recompute the max over
        # clean_df only when any rows were quarantined this run.
        if quarantined_count and rows_loaded > 0:
            new_wm = clean_df.agg(F.max(F.col(watermark_col))).collect()[0][0]
        elif quarantined_count and rows_loaded == 0:
            new_wm = None  # nothing clean to advance past; leave watermark untouched

        update_watermark(spark, source_system, source_table, new_wm, load_type)

    except SchemaChangeError as exc:
        status = "FAILED"
        error_message = str(exc)
        # CHANGED (v10.9): a breaking classification can now contain
        # multiple INDEPENDENT items, one per AFFECTED COLUMN -- not
        # just per category. Two columns removed in the same run
        # produce two entries here, each with its own change_id.
        for change in exc.changes:
            _record_alert(
                spark,
                run_id,
                exc.source_system,
                exc.source_table,
                severity=change["severity"],
                alert_type="SCHEMA_DRIFT",
                change_id=change["change_id"],
                message=format_schema_notification(
                    exc.source_system,
                    exc.source_table,
                    "breaking",
                    change["details"],
                    "FAILED — table skipped this run",
                    change_id=change["change_id"],
                    category=change["category"],
                    column=change["column"],
                ),
            )
    except Exception as exc:  # noqa: BLE001
        status = "FAILED"
        error_message = f"{exc}\n{traceback.format_exc()[-2000:]}"
        _record_alert(
            spark,
            run_id,
            source_system,
            source_table,
            severity="CRITICAL",
            alert_type="FAILURE",
            message=f"{source_system}.{source_table} failed (batch_id={batch_id}): {exc}",
        )
    finally:
        # 5. Log
        log_run(
            spark,
            source_system,
            source_table,
            load_type,
            batch_id,
            run_id,
            status,
            rows_loaded,
            error_message,
        )
        # Check if this was the last active table for this run_id; if
        # so, trigger run-summary directly.
        _maybe_trigger_summary(spark, run_id, active_table_count)

    if status == "FAILED":
        raise RuntimeError(f"Pipeline failed for {source_system}.{source_table}: {error_message}")


def get_param(name: str, default: str | None = None) -> str:
    """Resolve a job parameter from (in order): CLI args, Databricks
    widgets, or a provided default. Keeps main() runnable both as a
    python_wheel_task (job_parameters) and interactively via dbutils
    widgets from the notebook wrapper."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument(f"--{name}", dest=name, default=None)
    known, _ = parser.parse_known_args(sys.argv[1:])
    value = getattr(known, name, None)
    if value is not None:
        return value

    try:
        from databricks_poc.config.auth import get_dbutils

        return get_dbutils().widgets.get(name)
    except Exception:
        pass

    if default is not None:
        return default
    raise ValueError(f"Missing required parameter: {name}")


def main() -> None:
    run_id = get_param("run_id")
    source_table = get_param("source_table")
    load_type = get_param("load_type")
    merge_key = get_param("merge_key", default="")
    watermark_col = get_param("watermark_col", default="")
    # How many active tables are in this run, so this table's job can
    # tell whether it's the last one to finish.
    active_table_count = int(get_param("active_table_count"))
    # Identifies which source_registry row this table connects through.
    # ADF's Lookup/ForEach passes this alongside the existing
    # job_parameters (positional item()[4] in the Lookup array).
    source_system = get_param("source_system")

    spark = SparkSession.builder.getOrCreate()

    run(
        spark,
        source_table=source_table,
        load_type=load_type,
        merge_key=merge_key or None,
        watermark_col=watermark_col,
        run_id=run_id,
        active_table_count=active_table_count,
        source_system=source_system,
    )


if __name__ == "__main__":
    main()