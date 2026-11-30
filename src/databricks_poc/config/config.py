"""
config/config.py
=================
Single source of truth for every catalog-qualified table name, storage
path, and connection parameter used across the package. Nothing outside
this module should hardcode a table name, path, or Key Vault secret key.

v10.0 changes (see Implementation Plan Addendum, Section 6.1):
  - "quarantine_path" REMOVED. Quarantine now writes by table name only
    (see utils/dq_checks.py) — closes the RBAC-boundary gap (Item 5).
  - Primary Azure SQL access is via the GA Spark "sqlserver" connector
    (host/port/database + Key Vault secrets) — NOT a UC Preview
    CREATE CONNECTION object. "uc_connection_name" is retained only for
    the documented fallback path (Section 6.4).

CHANGED (unified ingestion rules): "check_constraints_table" and
"row_filters_table" replaced with "ingestion_rules_table", pointing at
datawarehouse_poc.control.ingestion_rules. It handles both column-level
domain rules (rule_scope='COLUMN') and source-side row filters (rule_scope='ROW').

IMPORTANT: replace the storage-account / SQL-server placeholder values
below with your environment's real values (or better: inject them via
Databricks Asset Bundle variables / job parameters per target).
"""

from __future__ import annotations

CONFIG: dict = {
    "env": "dev",

    # --- Unity Catalog namespace ---
    "uc_catalog": "datawarehouse_poc",
    "control_db": "control",
    "bronze_db": "bronze",
}


def _t(schema_key: str, table_name: str) -> str:
    """Compose a three-level, catalog-qualified UC table name instead of
    hardcoding it anywhere else in the codebase."""
    return f"{CONFIG['uc_catalog']}.{CONFIG[schema_key]}.{table_name}"


CONFIG.update(
    {
        # NEW: needed for the last-table-triggers-summary self-trigger mechanism.
        # The table job that detects it's the last to finish calls run-summary
        # directly via the Jobs API, using the same PAT-based auth ADF's
        # "Get Databricks PAT" activity already uses -- stored under a new
        # Key Vault secret name so it's independent of any ADF-side secret.
        "databricks_pat_secret_key": "databricks-pat",
        "databricks_host": "https://adb-<workspace-id>.<region>.azuredatabricks.net",
        # NOTE: Update run_summary_job_id with the new Job ID once the bundle
        # is deployed to the destination workspace (run-summary job).
        "run_summary_job_id": 0,

        # --- Control-plane tables (Unity Catalog, three-level namespace) ---
        "watermark_table": _t("control_db", "watermark"),
        "log_table": _t("control_db", "pipeline_log"),
        "schema_registry_table": _t("control_db", "table_schema_registry"),
        "table_registry_table": _t("control_db", "table_registry"),
        # "batch_log_table" REMOVED (post-v10.0 change): batch_log table and
        # its two ADF Web activities (BatchLogStart / BatchLogEnd) were
        # dropped from the design. Per-run status is still fully queryable
        # via pipeline_log grouped by run_id — see log_table below.
        "quarantine_table": _t("bronze_db", "quarantine"),
        "pipeline_alerts_table": _t("control_db", "pipeline_alerts"),
        # NEW: multi-source dispatcher lookup
        "source_registry_table": _t("control_db", "source_registry"),
        # Unified rule definitions: per-column domain checks (COLUMN scope)
        # and source-side row filters (ROW scope)
        "ingestion_rules_table": _t("control_db", "ingestion_rules"),

        # --- ADLS Gen2, accessed via UC External Locations ---
        # NOTE: replace <your-storage-account> with your ADLS Gen2 account name;
        # these must match the abfss:// paths bound to datawarehouse_bronze /
        # datawarehouse_control in Unity Catalog.
        "bronze_path": "abfss://bronze@<your-storage-account>.dfs.core.windows.net/",
        "control_path": "abfss://control@<your-storage-account>.dfs.core.windows.net/",
        "bronze_external_location": "datawarehouse_bronze",
        "control_external_location": "datawarehouse_control",
        # v10.0, Item 5: "quarantine_path" intentionally removed. Quarantine
        # is written via saveAsTable(CONFIG["quarantine_table"]) only.

        # --- Azure SQL (source) --- PRIMARY: GA Spark "sqlserver" connector ---
        "sql_server_secret_key": "sql-server",
        "sql_server_port": 1433,
        "sql_database_secret_key": "sql-database",
        "sql_server_user_secret_key": "sql-username",
        "sql_server_password_secret_key": "sql-password",

        # --- FALLBACK ONLY (v10.0, Item 3) --- not used by the default
        # reader path. Kept so the Section 6.4 fallback code (Preview JDBC
        # UC Connection) can be dropped in without a CONFIG redesign.
        "uc_connection_name": "azure_sql_conn",

        # --- Bronze partitioning / retention ---
        # ingestion_date is the immutable partition column: set once on
        # first insert, preserved across MERGE updates. Chosen over
        # updated_at to avoid MERGE file-relocation cost and partition
        # cardinality explosion.
        # CHANGED: Bronze audit/metadata column names are defined once here
        # and wrapped in underscores (_x_) so they can never collide with a
        # source column of the same name (e.g. a source table that has its
        # own batch_id). main_pipeline.py reads these keys instead of
        # hardcoding the names.
        "col_batch_id": "_batch_id_",
        "col_ingestion_date": "_ingestion_date_",
        "col_pipeline_run_date": "_pipeline_run_date_",
        "bronze_partition_column": "_ingestion_date_",  # CHANGED: was "ingestion_date"
        # 336h = 14 days. Tied to the weekly (Saturday full-load) pipeline
        # cadence rather than Delta's 7-day default. See Guidebook 17.2 —
        # this value alone does NOT configure retention; it must also be
        # applied via ALTER TABLE ... delta.deletedFileRetentionDuration
        # and an actual scheduled VACUUM job (see jobs/vacuum_job.py).
        "vacuum_retention_hours": 336,

        # --- Key Vault ---
        # Replace with the name of your Databricks-backed Azure Key Vault secret scope.
        # Create it in your Databricks workspace: Secrets → Create scope → back by Azure Key Vault.
        "keyvault_scope": "kv-your-scope-name",  # e.g. "kv-dwh-poc-scope"
        "notify_webhook_secret_key": "pipeline-alert-webhook",

        # --- MongoDB (example configuration) ---
        # Fallback only: get_mongo_dataframe() first tries
        # pymongo.MongoClient(...).get_default_database(), which reads the
        # database name out of the connection string's path segment
        # (…/example_warehouse?...). This CONFIG key is only used if
        # that path segment is missing from the stored connection string.
        "mongo_default_database": "example_warehouse",

        "use_change_tracking": False,

        # --- Source tables covered by this POC (AdventureWorksLT) ---
        # Recommended design — not restated verbatim in the source docs.
        # Mirrors the shape of table_registry rows so tests/local runs can
        # reference a concrete default list without querying UC.
        "default_source_tables": [
            "SalesLT.Customer",
            "SalesLT.Product",
            "SalesLT.ProductCategory",
            "SalesLT.SalesOrderHeader",
            "SalesLT.SalesOrderDetail",
            "SalesLT.Address",
            "SalesLT.CustomerAddress",
        ],
    }
)