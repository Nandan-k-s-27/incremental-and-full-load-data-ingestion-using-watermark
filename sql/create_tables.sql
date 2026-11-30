-- ============================================================================
-- create_tables.sql
-- Data Warehouse POC — Control Plane + Bronze DDL  (v10.11  — FINAL / CLEAN)
--
-- *** THIS IS THE SINGLE SOURCE OF TRUTH ***
-- All columns from every migration file (migration_schema_registry_status.sql,
-- migration_schema_registry_status.sql v10.7, migration_change_category.sql,
-- migration_affected_column.sql, migration_pipeline_alerts_change_id.sql,
-- migration_run_id_bigint_recreate.sql, migration_quarantine_reason.sql,
-- migration_check_constraints.sql, migration_row_filters.sql) have been
-- folded in here.
-- v10.11 adds registry_id BIGINT GENERATED ALWAYS AS IDENTITY to table_registry
-- as canonical surrogate key, and links dependent tables via registry_id.
-- Run this file once on a FRESH environment — no ALTER TABLE statements are
-- needed afterwards.  All tables are external-with-LOCATION to avoid
-- managed-table data loss risk on workspace drop.
--
-- Storage account : <your-storage-account>
--   control container : abfss://control@<your-storage-account>.dfs.core.windows.net/
--   bronze  container : abfss://bronze@<your-storage-account>.dfs.core.windows.net/
-- ============================================================================

-- ============================================================================
-- Catalog / schemas
-- ============================================================================
CREATE CATALOG IF NOT EXISTS datawarehouse_poc;
CREATE SCHEMA  IF NOT EXISTS datawarehouse_poc.control;
CREATE SCHEMA  IF NOT EXISTS datawarehouse_poc.bronze;

-- ============================================================================
-- 1. control.watermark
--    Tracks the high-watermark per (source_system, source_table) pair so
--    incremental loads can resume from the last successful position.
--
--    v10.x (multi-source naming fix): source_system added so two different
--    source systems with identically-named tables cannot share a single row.
--    v10.11: registry_id added linking to control.table_registry.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.watermark (
    registry_id     BIGINT,           -- FK to table_registry.registry_id
    source_system   STRING,           -- e.g. 'AdventureWorksLT', 'WWI_Src2'
    source_table    STRING NOT NULL,  -- e.g. 'SalesLT.Customer'
    last_watermark  STRING,
    updated_at      TIMESTAMP,
    updated_by      STRING            -- 'incremental' | 'full'
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/watermark';

-- ============================================================================
-- 2. control.pipeline_log
--    One row per table per pipeline run; tracks status, row counts, errors.
--
--    v10.0  : run_id column added (shared across all tables in one ADF run).
--    v10.x  : source_system added (multi-source naming fix).
--    v10.10 : run_id changed to BIGINT (format: yyyyMMddHHmm, e.g. 202609070246).
--             STRING -> BIGINT is not supported by ALTER COLUMN TYPE in Delta,
--             so the table is defined here with the final type from the start.
--    v10.11 : registry_id added linking to control.table_registry.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.pipeline_log (
    registry_id    BIGINT,   -- FK to table_registry.registry_id
    source_system  STRING,
    source_table   STRING,
    load_type      STRING,
    batch_id       STRING,   -- per-table, per-run identifier
    run_id         BIGINT,   -- v10.10: yyyyMMddHHmm (minute-precision, no suffix)
    status         STRING,
    rows_loaded    LONG,
    error_message  STRING,
    run_ts         TIMESTAMP
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/pipeline_log';

-- ============================================================================
-- 3. control.table_schema_registry
--    Stores a JSON snapshot of every source table's schema at each run so
--    schema drift (column additions, removals, type changes, size changes) can
--    be detected and alerted on.
--
--    Column history:
--      Original   : source_table, schema_json, recorded_at, change_type
--      v10.6/7    : status, change_id added (acknowledge-workflow)
--      v10.7      : column_metadata_json added (size-drift ground truth)
--      v10.x      : source_system added (multi-source naming fix)
--      v10.8      : change_category added (per-category drift)
--      v10.9      : affected_column added (per-column independence)
--      v10.11     : registry_id added linking to control.table_registry
--
--    status values:
--      'active'     -- the trusted baseline schema for this table right now
--      'pending'    -- a breaking change was detected but not yet acknowledged
--      'superseded' -- a former active row, replaced by a later baseline
--
--    change_type values (legacy column):
--      'initial' | 'additive' | 'breaking'
--
--    change_category values (v10.8, populated only for 'pending' rows):
--      'REMOVED' | 'RETYPED' | 'ADDED_NOT_NULL' | 'SIZE_DECREASED'
--
--    affected_column (v10.9): the single column name this pending row is
--      about, so two columns flagged in the same run get independent rows
--      and independent change_ids.  NULL for baseline ('active'/'initial'/
--      'additive') rows.
--
--    column_metadata_json shape (nullable -- absent for pre-v10.7 rows):
--      {"<col>": {"char_max_length": int|null,
--                 "numeric_precision": int|null,
--                 "numeric_scale": int|null}, ...}
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.table_schema_registry (
    registry_id          BIGINT,          -- FK to table_registry.registry_id
    source_system        STRING,          -- multi-source naming fix
    source_table         STRING NOT NULL,
    schema_json          STRING NOT NULL,
    recorded_at          TIMESTAMP,
    change_type          STRING,          -- 'initial' | 'additive' | 'breaking'
    status               STRING,          -- 'active' | 'pending' | 'superseded'
    change_id            STRING,          -- unique ID per recorded row
    column_metadata_json STRING,          -- v10.7: size-drift ground truth (nullable)
    change_category      STRING,          -- v10.8: 'REMOVED'|'RETYPED'|'ADDED_NOT_NULL'|'SIZE_DECREASED'
    affected_column      STRING           -- v10.9: column-level independence for pending rows
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/table_schema_registry';

-- ============================================================================
-- 4. control.table_registry
--    Central configuration table: one row per (source_system, source_table)
--    pair, controlling whether a table is active, how it is loaded, what its
--    merge key is, and SLA expectations.
--
--    v10.11: registry_id BIGINT GENERATED ALWAYS AS IDENTITY added as the
--    canonical surrogate primary key.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.table_registry (
    registry_id       BIGINT GENERATED ALWAYS AS IDENTITY,
    source_system     STRING NOT NULL,   -- e.g. 'AdventureWorksLT', 'WWI_Src2'
    source_table      STRING NOT NULL,   -- e.g. 'SalesLT.Customer'
    watermark_col     STRING,            -- e.g. 'ModifiedDate'; NULL for full-only tables
    load_type         STRING NOT NULL,   -- 'incremental' | 'full'
    merge_key         STRING,            -- primary/business key for downstream merges
    is_active         BOOLEAN NOT NULL,
    sla_minutes       INT,
    last_disabled_ts  TIMESTAMP,
    last_disabled_by  STRING,
    notes             STRING
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/table_registry';

-- ============================================================================
-- 5. control.pipeline_alerts
--    Collects per-table alert messages (schema drift, DQ quarantine, check-
--    constraint violations, generic failures) during a pipeline run WITHOUT
--    sending them immediately.  A separate summary step queries by run_id and
--    sends ONE consolidated Teams notification per run.
--
--    severity  : 'INFO' | 'WARNING' | 'CRITICAL'
--    alert_type: 'SCHEMA_DRIFT' | 'DQ_QUARANTINE' | 'FAILURE' | 'CHECK_CONSTRAINT'
--    sent      : defensive flag to prevent double-notification if the summary
--                step is re-run manually for the same run_id.
--    change_id : dedup key for per-column alerts. Used by:
--                - SCHEMA_DRIFT (v10.9.1): unique change_id per schema change
--                - CHECK_CONSTRAINT: column name (e.g. 'gender', 'age')
--                Prevents multiple independent alerts for the same table in
--                the same run from collapsing in send_run_summary.py.  NULL for
--                alert types not tied to a specific row/column.
--    source_system: multi-source naming fix.
--    v10.10: run_id is BIGINT (yyyyMMddHHmm).
--    v10.11: registry_id added linking to control.table_registry.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.pipeline_alerts (
    run_id         BIGINT   NOT NULL,  -- v10.10: yyyyMMddHHmm
    registry_id    BIGINT,             -- FK to table_registry.registry_id
    source_system  STRING,             -- multi-source naming fix
    source_table   STRING   NOT NULL,
    severity       STRING   NOT NULL,  -- 'INFO' | 'WARNING' | 'CRITICAL'
    alert_type     STRING   NOT NULL,  -- 'SCHEMA_DRIFT' | 'DQ_QUARANTINE' | 'FAILURE' | 'CHECK_CONSTRAINT'
    message        STRING   NOT NULL,
    change_id      STRING,             -- dedup key for per-column alerts (SCHEMA_DRIFT & CHECK_CONSTRAINT)
    created_at     TIMESTAMP,
    sent           BOOLEAN  NOT NULL
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/pipeline_alerts';

-- ============================================================================
-- 6. control.source_registry
--    One row per source system; holds the Databricks Secret scope keys
--    (NOT the secrets themselves) so the ingestion framework can look up
--    the right keys at runtime.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.source_registry (
    source_system        STRING  NOT NULL,  -- e.g. 'AdventureWorksLT'
    source_type          STRING  NOT NULL,  -- e.g. 'azuresql', 'postgresql'
    server_secret_key    STRING  NOT NULL,  -- Databricks secret scope key for server
    database_secret_key  STRING  NOT NULL,
    username_secret_key  STRING  NOT NULL,
    password_secret_key  STRING  NOT NULL,
    port                 INT     NOT NULL,
    is_active            BOOLEAN NOT NULL
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/source_registry';

-- ============================================================================
-- 7. control.ingestion_rules
--    Unified rule definitions for both column-level check constraints and
--    source-side row filters. Both are opt-in, per-(source_system, source_table)
--    with identical audit shape (is_active, created_at, created_by, notes).
--
--    rule_scope:
--      'COLUMN' -- Per-column value-domain rules (ENUM allowed-set, RANGE min/max,
--                  or NOT_NULL) enforced by check_constraints. Violation causes
--                  the failing row to be quarantined in bronze.quarantine.
--      'ROW'    -- Source-side row filtering applied DURING extraction (pushed
--                  into the source query or mongo match filter). column_name is
--                  NULL for ROW scope.
--
--    rule_type:
--      COLUMN scope : 'ENUM' | 'RANGE' | 'NOT_NULL'
--      ROW scope    : 'SQL' | 'MONGO_JSON'
--
--    rule_value:
--      allowed_values for ENUM (comma-separated e.g. 'male,female,other')
--      filter_expr for SQL / MONGO_JSON (e.g. "LogStatus = 'FAILED'")
--
--    min_value / max_value: RANGE only (DOUBLE)
--    is_active: flip to false to unblock a table or disable a filter without deleting history
--    v10.11: registry_id added linking to control.table_registry.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.ingestion_rules (
    registry_id     BIGINT,           -- FK to table_registry.registry_id
    source_system   STRING NOT NULL,
    source_table    STRING NOT NULL,
    rule_scope      STRING NOT NULL,  -- 'COLUMN' | 'ROW'
    column_name     STRING,           -- NULL for ROW scope
    rule_type       STRING NOT NULL,  -- 'ENUM'|'RANGE'|'NOT_NULL' (COLUMN) | 'SQL'|'MONGO_JSON' (ROW)
    rule_value      STRING,           -- allowed_values (ENUM) or filter_expr (SQL/MONGO_JSON)
    min_value       DOUBLE,           -- RANGE only
    max_value       DOUBLE,           -- RANGE only
    is_active       BOOLEAN NOT NULL,
    created_at      TIMESTAMP,
    created_by      STRING,
    notes           STRING
) USING DELTA
LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/ingestion_rules';

-- ============================================================================
-- 8. bronze.quarantine
--    Rows that failed DQ checks (merge-key null, not-null violations, or
--    check-constraint violations) are written here instead of Bronze.
--
--    quarantine_reason: 'DQ_CHECK' for merge_key/not_null failures; the
--      violated column name(s) (e.g. 'gender' or 'gender,age') for check-
--      constraint quarantines.  NULL for rows recorded before this column
--      was added.
--    source_system: multi-source naming fix.
--    v10.10: run_id is BIGINT (yyyyMMddHHmm).
--    v10.11: registry_id added linking to control.table_registry.
-- ============================================================================
CREATE TABLE IF NOT EXISTS datawarehouse_poc.bronze.quarantine (
    registry_id       BIGINT,    -- FK to table_registry.registry_id
    failed_row_json   STRING,
    source_system     STRING,    -- multi-source naming fix
    source_table      STRING,
    batch_id          STRING,
    run_id            BIGINT,    -- v10.10: yyyyMMddHHmm
    quarantined_at    TIMESTAMP,
    quarantine_reason STRING     -- 'DQ_CHECK' | '<violated column name(s)>'
) USING DELTA
LOCATION 'abfss://bronze@<your-storage-account>.dfs.core.windows.net/quarantine';

-- ============================================================================
-- Bronze table pattern
-- (One per active source table; created by the pipeline's first successful
-- write via saveAsTable.  Actual column lists are source-schema-dependent
-- and are not hardcoded here -- see ingestion/ingest_incremental.py /
-- ingest_full.py, which write via saveAsTable with partitionBy(_ingestion_date_).)
-- ============================================================================
-- Example shape for SalesLT.Customer (table name includes source_system prefix
-- after the multi-source naming fix in utils/naming.py):
--
-- CREATE TABLE IF NOT EXISTS datawarehouse_poc.bronze.AdventureWorksLT__Customer (
--     -- ... source columns ...
--     _ingestion_date_    DATE,      -- immutable partition column, set on first insert
--     _pipeline_run_date_ DATE,      -- refreshed on every touched row
--     _batch_id_          STRING     -- refreshed on every touched row
-- ) USING DELTA
-- PARTITIONED BY (_ingestion_date_)
-- LOCATION 'abfss://bronze@<your-storage-account>.dfs.core.windows.net/AdventureWorksLT__Customer';

-- ============================================================================
-- RBAC grants
-- POC-scale note: grants are made directly to the individual Databricks
-- account (instead of group-based) because the three custom account-level
-- groups (poc-analysts / poc-data-engineers / poc-admins) were not created
-- for this POC.  To move to the group-based model: create the groups in the
-- Account Console and swap the principal below for the group name(s).
-- ============================================================================
GRANT USE CATALOG ON CATALOG datawarehouse_poc TO `<your-user@example.com>`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA datawarehouse_poc.bronze  TO `<your-user@example.com>`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA datawarehouse_poc.control TO `<your-user@example.com>`;

-- ============================================================================
-- Seed data -- control.source_registry
-- ============================================================================
INSERT INTO datawarehouse_poc.control.source_registry
    (source_system, source_type, server_secret_key, database_secret_key,
     username_secret_key, password_secret_key, port, is_active)
VALUES
    ('AdventureWorksLT', 'azuresql',
     'sql-server',      'sql-database',      'sql-username',      'sql-password',      1433, true),
    ('WWI_Src2',         'azuresql',
     'sql-server-src2', 'sql-database-src2', 'sql-username-src2', 'sql-password-src2', 1433, true);

-- ============================================================================
-- Seed data -- control.table_registry
-- ============================================================================
INSERT INTO datawarehouse_poc.control.table_registry
    (source_system, source_table, watermark_col, load_type, merge_key, is_active, sla_minutes, notes)
VALUES
    -- AdventureWorksLT tables
    ('AdventureWorksLT', 'SalesLT.Customer',         'ModifiedDate', 'incremental', 'CustomerID',         true, 30, NULL),
    ('AdventureWorksLT', 'SalesLT.Product',          'ModifiedDate', 'incremental', 'ProductID',          true, 30, NULL),
    ('AdventureWorksLT', 'SalesLT.ProductCategory',  'ModifiedDate', 'incremental', 'ProductCategoryID',  true, 15, NULL),
    ('AdventureWorksLT', 'SalesLT.SalesOrderHeader', 'ModifiedDate', 'incremental', 'SalesOrderID',       true, 30, NULL),
    ('AdventureWorksLT', 'SalesLT.SalesOrderDetail', 'ModifiedDate', 'incremental', 'SalesOrderDetailID', true, 30, NULL),
    ('AdventureWorksLT', 'SalesLT.Address',          'ModifiedDate', 'incremental', 'AddressID',          true, 15, NULL),
    ('AdventureWorksLT', 'SalesLT.CustomerAddress',  'ModifiedDate', 'incremental', 'CustomerID',         true, 15, NULL),
    -- WWI_Src2 tables
    ('WWI_Src2', 'Warehouse.WWI_StockItems', 'ModifiedDate', 'incremental', 'StockItemID', true, 15, NULL),
    ('WWI_Src2', 'Sales.WWI_Customers',      'ModifiedDate', 'incremental', 'CustomerID',  true, 15, NULL),
    ('WWI_Src2', 'Sales.WWI_Orders',         'ModifiedDate', 'incremental', 'OrderID',     true, 30, NULL),
    ('WWI_Src2', 'Sales.WWI_OrderLines',     'ModifiedDate', 'incremental', 'OrderLineID', true, 30, NULL),
    ('WWI_Src2', 'Sales.WWI_Invoices',       'ModifiedDate', 'incremental', 'InvoiceID',   true, 30, NULL);

-- ============================================================================
-- Seed data -- control.ingestion_rules
-- Idempotent: each INSERT is guarded by NOT EXISTS for safe re-runs.
-- ============================================================================

-- Scenario 1: gender ENUM check on SalesLT.Customer (COLUMN scope)
INSERT INTO datawarehouse_poc.control.ingestion_rules
    (source_system, source_table, rule_scope, column_name, rule_type,
     rule_value, min_value, max_value, is_active, created_at, created_by, notes)
SELECT
    'AdventureWorksLT', 'SalesLT.Customer', 'COLUMN', 'gender', 'ENUM',
    'male,female,other', NULL, NULL, true,
    current_timestamp(), current_user(), 'Gender domain check'
WHERE NOT EXISTS (
    SELECT 1 FROM datawarehouse_poc.control.ingestion_rules
    WHERE source_system = 'AdventureWorksLT'
      AND source_table  = 'SalesLT.Customer'
      AND rule_scope    = 'COLUMN'
      AND column_name   = 'gender'
);

-- Scenario 2: age RANGE check (18-60 inclusive) on SalesLT.Customer (COLUMN scope)
INSERT INTO datawarehouse_poc.control.ingestion_rules
    (source_system, source_table, rule_scope, column_name, rule_type,
     rule_value, min_value, max_value, is_active, created_at, created_by, notes)
SELECT
    'AdventureWorksLT', 'SalesLT.Customer', 'COLUMN', 'age', 'RANGE',
    NULL, 18, 60, true,
    current_timestamp(), current_user(), 'Employee age must be 18-60'
WHERE NOT EXISTS (
    SELECT 1 FROM datawarehouse_poc.control.ingestion_rules
    WHERE source_system = 'AdventureWorksLT'
      AND source_table  = 'SalesLT.Customer'
      AND rule_scope    = 'COLUMN'
      AND column_name   = 'age'
);

-- Scenario 3: row filter to fetch only failed rows from the table (ROW scope)
INSERT INTO datawarehouse_poc.control.ingestion_rules
    (source_system, source_table, rule_scope, column_name, rule_type,
     rule_value, min_value, max_value, is_active, created_at, created_by, notes)
SELECT
    'AdventureWorksLT', 'SalesLT.SomeLogTable', 'ROW', NULL, 'SQL',
    "LogStatus = 'FAILED'", NULL, NULL, true,
    current_timestamp(), current_user(), 'Test: only FAILED rows should land in Bronze'
WHERE NOT EXISTS (
    SELECT 1 FROM datawarehouse_poc.control.ingestion_rules
    WHERE source_system = 'AdventureWorksLT'
      AND source_table  = 'SalesLT.SomeLogTable'
      AND rule_scope    = 'ROW'
);

-- ============================================================================
-- batch_log REMOVED (post-v10.0 decision): SLA tracking is no longer done
-- via a dedicated control.batch_log table.  If per-run SLA reporting is
-- needed again, reintroduce this table and the two ADF Web activities
-- (BatchLogStart / BatchLogEnd) that wrote to it.
-- ============================================================================

-- ============================================================================
-- END OF FILE
-- ============================================================================

INSERT INTO datawarehouse_poc.control.source_registry
(source_system, source_type, server_secret_key, database_secret_key, username_secret_key, password_secret_key, port, is_active)
VALUES
('MovieLens25M', 'azuresql', 'sql-server', 'movielens-database', 'sql-username', 'sql-password', 1433, true);

INSERT INTO datawarehouse_poc.control.table_registry
(source_table, watermark_col, load_type, merge_key, is_active, sla_minutes, source_system)
VALUES
('dbo.ratings', 'ModifiedDate', 'incremental', 'userId,movieId', true, 60, 'MovieLens25M');