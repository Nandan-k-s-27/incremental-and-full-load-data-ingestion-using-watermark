"""
ingestion/ingest_incremental.py
================================
v10.0: reader swapped from .format("jdbc") + databricks.connection
(Preview) to .format("sqlserver") (GA) with explicit host/port/database
options and Key Vault-sourced credentials (Item 3).

v10.3: return shape is a 3-tuple -- (dataframe, new_watermark,
schema_change) -- schema_change is the (change_type, details) tuple
returned by diff_and_classify(). Callers unpack 3 values.

MULTI-SOURCE (CHANGED): reader is no longer built inline against the
single-source CONFIG keys (sql_server_secret_key / sql_database_secret_key
/ ...). Signature now takes source_row -- a dict from
control.source_registry (source_type, server/database/username/password
secret key names, port) -- obtained via
reader_factory.get_source_row(spark, source_system) in main_pipeline.py.
The reader itself is built by reader_factory.get_reader(), which
dispatches on source_row["source_type"] (azuresql / postgresql).

MYSQL (CHANGED, 2026-09): mysql is now special-cased the same way mongodb
already is, bypassing get_reader() entirely. Serverless compute does not
support attaching a JVM/Maven library (cluster-scoped library install),
so the MySQL Connector/J JDBC driver JAR cannot be put on the classpath
-- routing mysql through the generic get_reader()/.option("dbtable")/
.load() path (as it previously was) reproduces the same
JDBC_DRIVER_NOT_FOUND failure mongodb was already routed around. mysql
now reads via reader_factory.get_mysql_dataframe() (mysql-connector-python
+ pandas), matching the mongodb/pymongo pattern. See reader_factory.py's
module docstring for the full explanation.

The Version 8.0 SQL-injection guard (_safe_watermark_literal), including
the v10.x fractional-seconds-to-3-digits truncation, is unchanged.

MULTI-SOURCE NAMING FIX (CHANGED): source_system (already present in
source_row) is now threaded into get_watermark() and diff_and_classify()
below, so both are keyed on (source_system, source_table) instead of
source_table alone -- otherwise two sources with a same-named table
would share one watermark row / schema-drift baseline. No new parameter
was needed here since source_row already carries source_system.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as spark_max

from databricks_poc.utils.watermark import get_watermark
from databricks_poc.utils.schema_registry import diff_and_classify
from databricks_poc.utils.row_filters import get_row_filter, as_mongo_filter_dict  # NEW
from databricks_poc.ingestion.reader_factory import (
    get_reader,
    get_mongo_dataframe,
    get_mysql_dataframe,  # CHANGED: mysql now special-cased like mongodb
    get_column_metadata,  # CHANGED (v10.7): renamed + extended (nullable + size)
)


def _safe_watermark_literal(last_wm) -> str:
    """Unchanged from v8.0/v10.x -- last_wm comes from the watermark
    control table, not a trusted static source, so it is validated
    before being interpolated into a query string. Fractional seconds
    are truncated to 3 digits (ms) -- Azure SQL's DATETIME string
    conversion rejects 6-digit microsecond literals."""
    import re

    text = str(last_wm)
    if not re.fullmatch(r"[0-9T:\-\. ]{1,32}", text):
        raise ValueError(
            f"Watermark value failed safety validation for SQL interpolation: {last_wm!r}"
        )

    match = re.fullmatch(r"(.*\.\d{3})\d{1,3}$", text)
    if match:
        text = match.group(1)

    return text


# CHANGED: signature now takes source_row (from source_registry) instead
# of relying on the single-source CONFIG keys.
def ingest_incremental(spark: SparkSession, source_row: dict, source_table: str, watermark_col: str):
    # CHANGED (multi-source naming fix): source_system pulled from
    # source_row and threaded into get_watermark() / diff_and_classify()
    # below.
    source_system = source_row["source_system"]
    last_wm = get_watermark(spark, source_system, source_table)
    source_type = source_row["source_type"]

    # CHANGED (mongodb support): mongodb reads via pymongo
    # (get_mongo_dataframe), NOT the Spark DataFrameReader path --
    # Databricks Serverless does not support attaching the Mongo Spark
    # Connector (a JVM/Maven library); see reader_factory.py module
    # docstring for the full explanation. Watermark filtering is
    # expressed as a pymongo query dict instead of a SQL WHERE clause
    # or aggregation pipeline.
    if source_type == "mongodb":
        from datetime import datetime

        try:
            wm_dt = datetime.fromisoformat(str(last_wm))
        except ValueError:
            # Watermark sentinel ("1900-01-01T00:00:00") or any other
            # unparseable value -- fall back to a safe low date so the
            # first run still pulls full history rather than erroring.
            wm_dt = datetime(1900, 1, 1)

        match_filter = {watermark_col: {"$gt": wm_dt}}

        # NEW (row-filter feature): merge in an admin-registered
        # control.ingestion_rules row (rule_scope='ROW'), if any, via $and -- e.g. only
        # documents where {"status": "FAILED"}. No-op (match_filter
        # unchanged) if nothing is registered/active for this table.
        row_filter = get_row_filter(spark, source_system, source_table, source_type)
        if row_filter:
            match_filter = {"$and": [match_filter, as_mongo_filter_dict(row_filter)]}

        df = get_mongo_dataframe(spark, source_row, source_table, match_filter=match_filter)

    # CHANGED (mysql support, 2026-09): mysql reads via
    # mysql-connector-python (get_mysql_dataframe), NOT the generic
    # get_reader()/.option("dbtable")/.load() path used by
    # azuresql/postgresql below -- Databricks Serverless does not
    # support attaching the MySQL Connector/J JDBC driver JAR (Maven/
    # library install unsupported; driver not pre-bundled due to GPL
    # licensing). See reader_factory.py module docstring.
    elif source_type == "mysql":
        safe_wm = _safe_watermark_literal(last_wm)

        # NEW (row-filter feature): row_filter.filter_expr, if any, is
        # ANDed onto the watermark predicate inside
        # get_mysql_dataframe(). No-op if nothing is registered/active.
        row_filter = get_row_filter(spark, source_system, source_table, source_type)
        if row_filter and row_filter["filter_type"] != "SQL":
            raise ValueError(
                f"ingestion_rules.rule_type must be 'SQL' for mysql "
                f"source_table={source_table!r}, got {row_filter['filter_type']!r}"
            )
        extra_where = row_filter["filter_expr"] if row_filter else None

        df = get_mysql_dataframe(
            spark, source_row, source_table,
            watermark_col=watermark_col, safe_wm=safe_wm,
            extra_where=extra_where,
        )

    else:
        reader = get_reader(spark, source_row)  # azuresql / postgresql only

        # CHANGED: azuresql (GA sqlserver connector) accepts "query"
        # directly. Generic jdbc-format sources (postgresql) don't
        # support the same "query" option semantics -- the filtered SQL
        # is wrapped as a derived-table subquery passed to "dbtable"
        # instead.
        safe_wm = _safe_watermark_literal(last_wm)
        query_text = (
            "SELECT * FROM "
            + source_table
            + " WHERE "
            + watermark_col
            + " > '"
            + safe_wm
            + "'"
        )

        # NEW (row-filter feature): row_filter.filter_expr, if any, is
        # ANDed onto the watermark predicate. No-op if nothing is
        # registered/active for this (source_system, source_table).
        row_filter = get_row_filter(spark, source_system, source_table, source_type)
        if row_filter:
            if row_filter["filter_type"] != "SQL":
                raise ValueError(
                    f"ingestion_rules.rule_type must be 'SQL' for "
                    f"source_type={source_type!r}, source_table={source_table!r}, "
                    f"got {row_filter['filter_type']!r}"
                )
            query_text += f" AND ({row_filter['filter_expr']})"

        if source_type == "azuresql":
            reader = reader.option("query", query_text)
        else:
            reader = reader.option("dbtable", f"({query_text}) AS src")

        df = reader.load()

    # CHANGED (v10.6/v10.7): fetch ground-truth column metadata (nullable
    # + size) from the source's own catalog before classifying --
    # df.schema alone is unreliable for the GA sqlserver connector,
    # confirmed for both NOT NULL (reports nullable=True regardless) and
    # VARCHAR length (reports no length at all), on both "dbtable" and
    # "query" read paths. See reader_factory.get_column_metadata()
    # docstring for the full explanation.
    column_metadata = get_column_metadata(spark, source_row, source_table)
    nullability_override = {
        name: meta["nullable"] for name, meta in column_metadata.items()
    }
    schema_change = diff_and_classify(
        spark, source_system, source_table, df.schema, nullability_override, column_metadata
    )

    new_wm = df.agg(spark_max(col(watermark_col))).collect()[0][0]
    return df, new_wm, schema_change