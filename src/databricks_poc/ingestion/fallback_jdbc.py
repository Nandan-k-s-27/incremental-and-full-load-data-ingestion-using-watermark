"""
ingestion/fallback_jdbc.py
===========================
Documented fallback #1 (v10.0, Section 6.4) — NOT used by the default
reader path (ingest_incremental.py / ingest_full.py). Kept so this code
can be dropped in without a CONFIG redesign if the GA "sqlserver"
connector is ever ruled out by a future org policy.

Adopt only if a future need specifically calls for the Unity Catalog
Preview connection-object model. Requires a one-time SQL step that the
GA path does not:

    CREATE CONNECTION azure_sql_conn TYPE jdbc
    OPTIONS (
      host '<sql_server_host>',
      port '1433',
      user secret('databricks-kv-scope', 'jdbc-user'),
      password secret('databricks-kv-scope', 'jdbc-password')
    );

Fallback #2 (Lakehouse Federation, full UC-native foreign-catalog
governance) is the larger rewrite of the two and is not code-scaffolded
here — see the Guidebook Section 6.4 for its adoption criteria.

MULTI-SOURCE NAMING FIX (CHANGED): this dormant fallback wasn't wired
into main_pipeline.py's active call path, but diff_and_classify() now
requires source_system as well as source_table -- updated here too so
this stays a drop-in replacement if it's ever activated, rather than
silently breaking the day someone flips to this fallback.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, max as spark_max

from databricks_poc.utils.schema_registry import diff_and_classify
from databricks_poc.config.config import CONFIG


def ingest_full_via_uc_connection(
    spark: SparkSession, source_system: str, source_table: str, watermark_col: str
):
    """Fallback full-load reader using the Preview JDBC UC Connection
    object instead of the GA sqlserver connector. Not exercised by the
    default pipeline; provided for documented-fallback completeness.

    CHANGED: takes `source_system` (matching the active ingest_full.py
    signature) so diff_and_classify()'s schema-drift baseline stays
    scoped per-source if this fallback is ever activated."""
    df = (
        spark.read.format("jdbc")
        .option("databricks.connection", CONFIG["uc_connection_name"])
        .option("dbtable", source_table)
        .load()
    )
    diff_and_classify(spark, source_system, source_table, df.schema)
    new_wm = df.agg(spark_max(col(watermark_col))).collect()[0][0]
    return df, new_wm
