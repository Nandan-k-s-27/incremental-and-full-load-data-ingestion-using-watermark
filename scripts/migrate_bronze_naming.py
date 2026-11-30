"""
scripts/migrate_bronze_naming.py
==================================
v2 (CHANGED): this is now a SECOND-HOP migration. Your Bronze tables
are currently named under the FIRST naming fix's convention
("{source_system}__{schema}__{table}", e.g.
"AdventureWorksLT__SalesLT__Customer") -- this script renames them
again, to the v2 table-first convention from utils/naming.py
("{table}_{source_system}", e.g. "Customer_AdventureWorksLT").

_old_bronze_identifier() below reproduces the FIRST fix's naming logic
exactly (source_system__schema__table, schema omitted when absent) so
this script can locate today's live tables. It is NOT the original
pre-any-fix naming (bare table name) -- if you have tables that were
never migrated past that original state, run the OLDER version of this
script (or a manual DEEP CLONE) for those first; this script will
report them as "does not exist" and skip them rather than silently
doing the wrong thing.

Why this can't be a plain ALTER TABLE ... RENAME TO: Delta's external
LOCATION doesn't move with a catalog rename -- the underlying files
would stay in the old ADLS folder while the catalog entry pointed at a
new name. This script instead:

  1. DEEP CLONEs each old-named table's data to the new LOCATION.
  2. Registers the clone as a new external table under the new name.
  3. Verifies row counts match between old and new before touching
     anything else.
  4. Leaves the OLD (double-underscore) table and ADLS folder
     completely untouched -- never drops or deletes anything by
     default. Run with --drop-old only after manually confirming the
     new tables are correct.

IMPORTANT -- PII masking (unrelated to this script, but blocks it if
skipped): if a schema-level column-mask POLICY is active on
datawarehouse_poc.bronze (see your PII implementation plan), DEEP CLONE will
fail with COLUMN_MASKS_TABLE_CLONE_SOURCE_NOT_SUPPORTED on any table
with a masked column. Drop the policy before running this script, then
recreate it AND re-apply column tags to the new table names afterward
-- tags do NOT carry over through DEEP CLONE. See the accompanying SQL
migration for the exact statements.

Safe to re-run: skipped if the new-named table already exists.

Usage (from a Databricks notebook / one-off job, live Spark context
required):

    python scripts/migrate_bronze_naming.py                 # clone only (default, safe)
    python scripts/migrate_bronze_naming.py --drop-old       # clone + verify + drop old tables
    python scripts/migrate_bronze_naming.py --dry-run        # print the plan, touch nothing
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG
from databricks_poc.utils.naming import bronze_location, bronze_table_name

_OLD_DELIM = "__"  # the FIRST fix's delimiter -- see module docstring


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Rename existing Bronze tables from the source_system__schema__table "
        "convention to the v2 table_source_system convention."
    )
    parser.add_argument(
        "--drop-old",
        action="store_true",
        help="After a successful clone + row-count verification, drop the OLD "
        "(double-underscore) table. Without this flag, the script only clones "
        "-- old tables/data are left untouched so you can verify before committing.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the old-name -> new-name plan for every active table_registry "
        "row and exit without touching anything.",
    )
    return parser.parse_args()


def _old_bronze_identifier(source_system: str, source_table: str) -> str:
    """Reproduces the FIRST naming fix's logic exactly
    (source_system__schema__table, schema omitted when source_table has
    none) so this script can locate today's live tables. NOT the
    original pre-any-fix bare-table-name convention -- see module
    docstring."""
    schema, _, table = source_table.rpartition(".")
    parts = [source_system]
    if schema:
        parts.append(schema)
    parts.append(table)
    return _OLD_DELIM.join(parts)


def _old_bronze_table_name(source_system: str, source_table: str) -> str:
    return f"{CONFIG['uc_catalog']}.{CONFIG['bronze_db']}.{_old_bronze_identifier(source_system, source_table)}"


def _old_bronze_location(source_system: str, source_table: str) -> str:
    return CONFIG["bronze_path"].rstrip("/") + "/" + _old_bronze_identifier(source_system, source_table)


def _fetch_active_tables(spark: SparkSession) -> list[dict]:
    rows = spark.sql(
        f"""
        SELECT source_system, source_table
        FROM {CONFIG['table_registry_table']}
        WHERE is_active = true
        ORDER BY source_system, source_table
        """
    ).collect()
    return [row.asDict() for row in rows]


def main() -> None:
    args = _parse_args()
    spark = SparkSession.builder.getOrCreate()

    tables = _fetch_active_tables(spark)
    print(f"Found {len(tables)} active table_registry row(s).\n")

    plan = []
    for row in tables:
        source_system = row["source_system"]
        source_table = row["source_table"]
        old_table = _old_bronze_table_name(source_system, source_table)
        new_table = bronze_table_name(source_system, source_table)
        old_location = _old_bronze_location(source_system, source_table)
        new_location = bronze_location(source_system, source_table)
        plan.append((source_system, source_table, old_table, new_table, old_location, new_location))
        print(f"  {source_system}.{source_table}")
        print(f"    {old_table}  ->  {new_table}")

    if args.dry_run:
        print("\nDry run only -- nothing was changed.")
        return

    print()
    for source_system, source_table, old_table, new_table, old_location, new_location in plan:
        if not spark.catalog.tableExists(old_table):
            print(f"SKIP  {old_table} does not exist yet -- nothing to migrate for this table.")
            continue

        if spark.catalog.tableExists(new_table):
            print(f"SKIP  {new_table} already exists -- already migrated.")
            continue

        old_count = spark.table(old_table).count()

        print(f"CLONE {old_table} -> {new_table} ({old_count} rows) ...")
        spark.sql(
            f"CREATE TABLE {new_table} DEEP CLONE {old_table} LOCATION '{new_location}'"
        )

        new_count = spark.table(new_table).count()
        if new_count != old_count:
            raise RuntimeError(
                f"Row count mismatch after clone for {source_system}.{source_table}: "
                f"old={old_count} new={new_count}. NOT dropping the old table. "
                f"Investigate before re-running."
            )
        print(f"  OK  row counts match ({new_count}).")

        if args.drop_old:
            print(f"  DROP  {old_table} (catalog entry only -- external Delta table, "
                  f"files at {old_location} remain in ADLS until manually removed.)")
            spark.sql(f"DROP TABLE {old_table}")

    print("\nDone.")
    if not args.drop_old:
        print(
            "Old (double-underscore) tables were left in place. Once you've verified "
            "the new tables and re-applied PII tags, re-run with --drop-old to clean up, "
            "or drop them manually."
        )


if __name__ == "__main__":
    main()