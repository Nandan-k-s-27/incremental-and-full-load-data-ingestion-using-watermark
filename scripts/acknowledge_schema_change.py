"""
scripts/acknowledge_schema_change.py
=====================================
v10.4: the human "yes, I've reviewed this, accept it" step for a
breaking schema change. Run this manually (not part of the automated
pipeline) after reviewing a [Schema Drift] ... BREAKING Teams alert.

Until this is run with the correct source_system/source_table/change_id,
the affected table's comparison baseline in
control.table_schema_registry stays on the OLD schema -- meaning every
ingestion attempt for that table (including automatic Databricks Job
task retries) will keep raising SchemaChangeError and failing, by
design (see utils/schema_registry.py module docstring).

MULTI-SOURCE NAMING FIX (CHANGED): `--source-system` is now a required
argument, threaded into acknowledge_schema_change(). Before this
change, acknowledging by source_table alone meant an engineer
acknowledging a change for one source could accidentally match (or
silently fail to match) a pending row belonging to a DIFFERENT source
with the same source_table string. The [Schema Drift] Teams alert now
prints "{source_system}.{source_table}" in its header (see
schema_registry.format_schema_notification()), so copy the source
system straight from there.

Usage (from a Databricks notebook, or via `databricks bundle run` /
a one-off job, since dbutils/Spark context is required):

    python scripts/acknowledge_schema_change.py \\
        --source-system "AdventureWorksLT" \\
        --source-table "SalesLT.ProductCategory" \\
        --change-id "3f9a1c2e-....."

Or interactively inside a notebook:

    from databricks_poc.utils.schema_registry import acknowledge_schema_change
    acknowledge_schema_change(spark, "AdventureWorksLT", "SalesLT.ProductCategory", "3f9a1c2e-.....")

This script is a thin CLI wrapper around that same function, intended
for the case where a data engineer wants a single, unambiguous,
auditable command to run rather than opening a notebook and typing
Python by hand. It requires a live Spark/dbutils context (Databricks
Repos, a notebook %run, or a one-off job task) -- it cannot run purely
locally, since it needs to reach the actual Unity Catalog table.
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import SparkSession

# This stays utils.schema_registry -- that's the module/file name
# (unchanged by the table rename), NOT the table name. Only
# CONFIG["schema_registry_table"]'s VALUE points at
# control.table_schema_registry; the module path here was never
# supposed to move.
from databricks_poc.config.config import CONFIG
from databricks_poc.utils.schema_registry import (
    NoPendingSchemaChangeError,
    acknowledge_schema_change,
)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Acknowledge a pending breaking schema change, promoting it to "
            "the active comparison baseline for future ingestion runs."
        )
    )
    parser.add_argument(
        "--source-system",
        required=True,
        help="Exact source_system value as it appears in control.source_registry "
        "and in the '[Schema Drift] {source_system}.{source_table}' Teams alert "
        "header, e.g. 'AdventureWorksLT'.",
    )
    parser.add_argument(
        "--source-table",
        required=True,
        help="Exact source_table value as it appears in control.table_registry "
        "and the [Schema Drift] Teams alert, e.g. 'SalesLT.ProductCategory'.",
    )
    parser.add_argument(
        "--change-id",
        required=True,
        help="The change_id from the [Schema Drift] ... BREAKING Teams alert "
        "or from a SELECT against control.table_schema_registry WHERE status='pending'.",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    spark = SparkSession.builder.getOrCreate()

    print(
        f"Acknowledging schema change for '{args.source_system}.{args.source_table}' "
        f"(change_id={args.change_id})..."
    )

    try:
        acknowledge_schema_change(spark, args.source_system, args.source_table, args.change_id)
    except NoPendingSchemaChangeError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        print(
            "Tip: run "
            f"SELECT change_id, recorded_at, change_type FROM "
            f"{CONFIG['schema_registry_table']} "
            f"WHERE source_system = '{args.source_system}' "
            f"AND source_table = '{args.source_table}' AND status = 'pending' "
            "to find the correct change_id, or confirm it hasn't already "
            "been acknowledged.",
            file=sys.stderr,
        )
        sys.exit(1)

    print(
        f"Done. '{args.source_system}.{args.source_table}' will now use the "
        "newly-accepted schema as its comparison baseline on the next "
        "ingestion run."
    )


if __name__ == "__main__":
    main()
