"""
ingestion/ingest_full.py
=========================
v10.0: reader swapped from .format("jdbc") + databricks.connection
(Preview) to .format("sqlserver") (GA).

v10.3: return shape is a 3-tuple -- (dataframe, new_watermark,
schema_change).

MULTI-SOURCE (CHANGED): signature now takes source_row (from
control.source_registry) instead of the single-source CONFIG keys --
see ingest_incremental.py for the full rationale.

MYSQL (CHANGED, 2026-09): mysql is now special-cased the same way
mongodb already is, bypassing get_reader() entirely -- Serverless
compute does not support attaching the MySQL Connector/J JDBC driver
JAR (Maven/library install unsupported; driver not pre-bundled due to
GPL licensing). Routing mysql through the generic get_reader()/
.option("dbtable")/.load() path (as it previously was) reproduces the
same JDBC_DRIVER_NOT_FOUND failure mongodb was already routed around.
mysql now reads via reader_factory.get_mysql_dataframe()
(mysql-connector-python + pandas), matching the mongodb/pymongo
pattern. See reader_factory.py's module docstring and
ingest_incremental.py for the full rationale.

Used on the Saturday full-load trigger (Section 10.3). No watermark
filter is applied -- the entire source table is read (via .option(
"dbtable", source_table) for azuresql/postgresql, or an unfiltered
SELECT * for mysql/mongodb).

MULTI-SOURCE NAMING FIX (CHANGED): source_system (already present in
source_row) is now threaded into diff_and_classify() below, so the
schema-drift baseline is keyed on (source_system, source_table) instead
of source_table alone.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as spark_max

from databricks_poc.utils.schema_registry import diff_and_classify
from databricks_poc.utils.row_filters import get_row_filter, as_mongo_filter_dict  # NEW
from databricks_poc.ingestion.reader_factory import (
    get_reader,
    get_mongo_dataframe,
    get_mysql_dataframe,  # CHANGED: mysql now special-cased like mongodb
    get_column_metadata,  # CHANGED (v10.7): renamed + extended (nullable + size)
)


def ingest_full(spark: SparkSession, source_row: dict, source_table: str, watermark_col: str):
    # CHANGED (multi-source naming fix): source_system pulled from
    # source_row and threaded into diff_and_classify() below.
    source_system = source_row["source_system"]
    source_type = source_row["source_type"]

    # CHANGED (mongodb support): mongodb reads the full collection via
    # pymongo (get_mongo_dataframe), NOT the Spark DataFrameReader path
    # -- see reader_factory.py module docstring and
    # ingest_incremental.py for the full rationale (Serverless does not
    # support attaching the Mongo Spark Connector JVM library).
    # NEW (row-filter feature): looked up once, applied per source_type
    # below exactly like ingest_incremental.py. No-op (full,
    # unfiltered read, unchanged from before this feature existed) if
    # nothing is registered/active for this (source_system, source_table).
    row_filter = get_row_filter(spark, source_system, source_table, source_type)

    if source_type == "mongodb":
        match_filter = None
        if row_filter:
            match_filter = as_mongo_filter_dict(row_filter)
        df = get_mongo_dataframe(spark, source_row, source_table, match_filter=match_filter)

    # CHANGED (mysql support, 2026-09): mysql reads the full table via
    # mysql-connector-python (get_mysql_dataframe), NOT the generic
    # get_reader()/.option("dbtable")/.load() path used by
    # azuresql/postgresql below. No watermark_col/safe_wm passed --
    # get_mysql_dataframe() falls back to an unfiltered SELECT * when
    # no watermark AND no row filter apply.
    elif source_type == "mysql":
        if row_filter and row_filter["filter_type"] != "SQL":
            raise ValueError(
                f"ingestion_rules.rule_type must be 'SQL' for mysql "
                f"source_table={source_table!r}, got {row_filter['filter_type']!r}"
            )
        extra_where = row_filter["filter_expr"] if row_filter else None
        df = get_mysql_dataframe(spark, source_row, source_table, extra_where=extra_where)

    else:
        reader = get_reader(spark, source_row)  # azuresql / postgresql only

        if row_filter:
            if row_filter["filter_type"] != "SQL":
                raise ValueError(
                    f"ingestion_rules.rule_type must be 'SQL' for "
                    f"source_type={source_type!r}, source_table={source_table!r}, "
                    f"got {row_filter['filter_type']!r}"
                )
            # Full load + a registered filter: can no longer use plain
            # .option("dbtable", source_table) -- wrap as a filtered
            # subquery, same "query"/"dbtable" split as
            # ingest_incremental.py's watermark predicate.
            filtered_sql = f"SELECT * FROM {source_table} WHERE {row_filter['filter_expr']}"
            if source_type == "azuresql":
                reader = reader.option("query", filtered_sql)
            else:
                reader = reader.option("dbtable", f"({filtered_sql}) AS src")
        else:
            reader = reader.option("dbtable", source_table)

        df = reader.load()

    # CHANGED (v10.6/v10.7): same ground-truth column metadata (nullable
    # + size) lookup as ingest_incremental.py -- df.schema is unreliable
    # for the GA sqlserver connector regardless of read path. See
    # reader_factory.get_column_metadata() docstring.
    column_metadata = get_column_metadata(spark, source_row, source_table)
    nullability_override = {
        name: meta["nullable"] for name, meta in column_metadata.items()
    }
    schema_change = diff_and_classify(
        spark, source_system, source_table, df.schema, nullability_override, column_metadata
    )

    new_wm = df.agg(spark_max(col(watermark_col))).collect()[0][0]
    return df, new_wm, schema_change