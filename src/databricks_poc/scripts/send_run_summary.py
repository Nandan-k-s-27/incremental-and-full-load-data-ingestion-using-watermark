"""
scripts/send_run_summary.py
=============================
v10.6: the "collect and send once" step. Run this ONCE, after ADF's
ForEach has finished dispatching every table's job for a given run_id
(Guidebook Section 10.2 -- fits naturally right where BatchLogEnd
already runs, after the ForEach + failure check).

Reads every row in control.pipeline_alerts for the given run_id,
builds ONE consolidated Teams message -- N/M tables succeeded, followed
by every unsent alert numbered in order -- and sends a single webhook
call. At scale (e.g. 300 tables, 50 alerts in one run), separate Teams
messages per alert become easy to miss while scrolling; one message
with every alert numbered guarantees nothing goes unseen. Also queries
control.pipeline_log for the same run_id so the summary always states
the overall run outcome, even on a fully clean run with zero alerts
(so a quiet night still produces a "ran clean" message rather than
silence).

After sending, marks every summarized alert row as sent = true, so a
manual re-run of this script for the same run_id (e.g. while debugging)
does not re-notify for alerts already reported.

MULTI-SOURCE NAMING FIX (CHANGED): dedup/partitioning in both
_fetch_alerts() and _fetch_run_summary() now includes `source_system`
alongside `source_table`. Before this change, two different sources
with a same-named table in the same run would fall into the same
PARTITION BY bucket and get incorrectly merged/deduped against each
other -- e.g. one source's retry-generated duplicate alert could
suppress a genuinely different alert from the other source. Both
functions also now SELECT/display source_system so the summary message
itself is unambiguous when multiple sources are registered.

CHANGED (v10.10): run_id is now BIGINT in pipeline_log and
pipeline_alerts (was STRING; see sql/
migration_run_id_bigint_recreate.sql). Every WHERE run_id = '...'
comparison in this file now uses CAST('...' AS BIGINT) to match --
run_id itself is still passed around as a Python str (ADF/Databricks
Jobs API job parameters are always strings) end to end.

Usage: intended to run with a live Spark/dbutils context (a Databricks
notebook, a %run, or -- most realistically for production -- wired in
as a second task in the main-pipeline job or a small dedicated job,
triggered by ADF right after the ForEach completes, with run_id passed
as a job parameter the same way every table's task already receives
it):

    python scripts/send_run_summary.py --run-id "<the-run-id>"
"""

from __future__ import annotations

import argparse
import json
import urllib.request

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG
from databricks_poc.config.auth import get_webhook_url

_SEVERITY_ORDER = {"CRITICAL": 0, "WARNING": 1, "INFO": 2}


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Send one consolidated Teams summary for a pipeline run."
    )
    parser.add_argument(
        "--run-id",
        required=True,
        help="The run_id shared by every table's job invocation in this "
        "ADF pipeline execution (Guidebook Section 10 -- generated once "
        "via @pipeline().RunId).",
    )
    return parser.parse_args()


def _fetch_alerts(spark: SparkSession, run_id: str) -> list[dict]:
    """Dedupe to the LATEST alert per (source_system, source_table,
    alert_type, change_id). A retried task attempt (job-level retry,
    e.g. after a transient failure) re-runs main_pipeline.run() from
    scratch and can write a fresh row here for the same run_id --
    without this dedupe, one table that failed multiple attempts in a
    row produces multiple near-identical alert rows in the Teams
    summary instead of 1.

    CHANGED: source_system is part of the PARTITION BY key (not just
    source_table) -- otherwise two different sources' alerts for a
    same-named table would incorrectly dedupe against each other.

    CHANGED (v10.9.1): `change_id` is also part of the PARTITION BY key
    -- fixes a real bug where two genuinely INDEPENDENT alerts for the
    same table and alert_type (e.g. two different columns each raising
    their own SCHEMA_DRIFT change_id, per the v10.8/v10.9 per-column
    redesign) were incorrectly collapsed into one, silently dropping
    the other. Confirmed live 2026-09-06: two columns dropped from
    SalesLT.Address in one run correctly minted two independent
    change_ids in table_schema_registry, but the Teams summary showed
    only one alert. Alert types with no change_id (NULL) still group
    together under standard SQL window-function NULL semantics, so
    this preserves the original retry-collapsing behavior for any
    alert not tied to a specific change_id.
    """
    safe_run_id = run_id.replace("'", "''")
    rows = spark.sql(
        f"""
        SELECT source_system, source_table, severity, alert_type, message, change_id
        FROM (
            SELECT
                source_system, source_table, severity, alert_type, message, change_id, created_at,
                ROW_NUMBER() OVER (
                    PARTITION BY source_system, source_table, alert_type, change_id
                    ORDER BY created_at DESC
                ) AS rn
            FROM {CONFIG['pipeline_alerts_table']}
            WHERE run_id = CAST('{safe_run_id}' AS BIGINT)
              AND sent = false
        )
        WHERE rn = 1
        ORDER BY source_system, source_table
        """
    ).collect()
    return [row.asDict() for row in rows]


def _fetch_run_summary(spark: SparkSession, run_id: str) -> tuple[int, int, int]:
    """Returns (succeeded_count, total_count, rows_loaded) for this run_id,
    from pipeline_log. Dedupe to the LATEST pipeline_log row per
    (source_system, source_table) before counting/summing (see docstring
    above for why -- job-level task retries write a new row per attempt,
    all sharing the same run_id).

    CHANGED: source_system is now part of the PARTITION BY key, for the
    same reason as _fetch_alerts() above.
    """
    safe_run_id = run_id.replace("'", "''")
    row = spark.sql(
        f"""
        SELECT
            SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS succeeded,
            COUNT(*) AS total,
            SUM(COALESCE(rows_loaded, 0)) AS rows_loaded
        FROM (
            SELECT
                source_system, source_table, status, rows_loaded,
                ROW_NUMBER() OVER (
                    PARTITION BY source_system, source_table
                    ORDER BY run_ts DESC
                ) AS rn
            FROM {CONFIG['log_table']}
            WHERE run_id = CAST('{safe_run_id}' AS BIGINT)
        )
        WHERE rn = 1
        """
    ).collect()[0]
    return int(row["succeeded"] or 0), int(row["total"] or 0), int(row["rows_loaded"] or 0)


def _build_summary_message(
    run_id: str, succeeded: int, total: int, rows_loaded: int, alerts: list[dict]
) -> str:
    failed = total - succeeded
    success_rate = f"{(succeeded / total * 100):.1f}%" if total else "N/A"

    lines = [
        "BRONZE INGESTION SUMMARY",
        f"Run ID: {run_id}",
        f"Total Tables: {total}",
        f"Successful: {succeeded}",
        f"Failed: {failed}",
        f"Success Rate: {success_rate}",
        f"Rows Loaded: {rows_loaded}",
    ]

    if not alerts:
        lines.append("")
        lines.append("No alerts this run. ✅")
        return "\n".join(lines)

    alerts_sorted = sorted(alerts, key=lambda a: _SEVERITY_ORDER.get(a["severity"], 99))

    lines.append("")
    lines.append("ALERTS")
    lines.append(f"{len(alerts_sorted)} alert(s):")
    for i, alert in enumerate(alerts_sorted, start=1):
        lines.append("")
        lines.append(f"{i}. {alert['message']}")

    return "\n".join(lines)

def _send_teams_message(spark: SparkSession, message: str) -> None:
    # Double every newline before sending. format_schema_notification()
    # and _build_summary_message() both separate fields/alerts with a
    # single '\n' -- fine for SQL/log storage, but Teams' Markdown-
    # rendered text field collapses a single '\n' into a space. Doubling
    # it forces a real paragraph break per field/alert without touching
    # the stored message text (which stays clean for pipeline_log.
    # error_message / SQL review).
    url = get_webhook_url(spark)
    teams_message = message.replace("\n", "\n\n")
    payload = json.dumps({"text": teams_message}).encode("utf-8")
    req = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json"}
    )
    urllib.request.urlopen(req, timeout=10)  # noqa: S310


def _mark_alerts_sent(spark: SparkSession, run_id: str) -> None:
    safe_run_id = run_id.replace("'", "''")
    spark.sql(
        f"""
        UPDATE {CONFIG['pipeline_alerts_table']}
        SET sent = true
        WHERE run_id = CAST('{safe_run_id}' AS BIGINT)
          AND sent = false
        """
    )


def main() -> None:
    args = _parse_args()
    spark = SparkSession.builder.getOrCreate()

    alerts = _fetch_alerts(spark, args.run_id)
    succeeded, total, rows_loaded = _fetch_run_summary(spark, args.run_id)
    message = _build_summary_message(args.run_id, succeeded, total, rows_loaded, alerts)
    print(message)
    print(f"\nSending summary for run_id={args.run_id} ({len(alerts)} unsent alert(s))...")

    _send_teams_message(spark, message)
    _mark_alerts_sent(spark, args.run_id)

    print("Done.")


if __name__ == "__main__":
    main()