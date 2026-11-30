# Azure Databricks Data Warehouse (Serverless + Unity Catalog)

![Architecture: Sources to Databricks to ADLS Gen2](docs/architecture.jpg)

A production-grade, multi-source **Bronze Data Lakehouse** running on **Azure Databricks Serverless compute**, governed by **Unity Catalog**, and persisted to **Azure Data Lake Storage (ADLS) Gen2** as Delta Lake tables.

---

## 📌 Architecture & Capabilities Overview

This solution provides metadata-driven ingestion pipelines, robust control planes, granular schema drift governance, row-level quarantine routing, and consolidated operations alerting across multiple relational and NoSQL source systems. 

### Key Highlights
- **Multi-Source Ingestion**: Ingests relational databases (Azure SQL, PostgreSQL, MySQL) and NoSQL collections (MongoDB) into standardized Delta tables.
- **Enterprise Governance**: Governed under a 3-level Unity Catalog namespace (`datawarehouse_poc.bronze.*` and `datawarehouse_poc.control.*`).
- **Resilient Control Plane**: Metadata-driven orchestration with high-watermark tracking, audit logging, quarantine routing for invalid records, and automated retention cleanup (VACUUM).
- **Smart Schema Drift Protection**: Granular, column-level schema drift detection. Safe changes (additive columns, widening types) are absorbed automatically; breaking changes (dropped columns, unsafe retypes) halt execution safely until human review.
- **Batched Operational Alerts**: Consolidated run summaries sent via Microsoft Teams webhooks, eliminating midnight alert fatigue.
- **Production CI/CD**: Packaged as a clean Python wheel (`databricks_poc`), managed via **Databricks Asset Bundles (DABs)**, and deployed automatically through **GitHub Actions**.

---

## 🗺️ System Architecture

The diagram below illustrates how external data sources, security boundaries, orchestration, Databricks serverless compute, storage, and notifications connect:

```mermaid
flowchart TB
    subgraph Sources["Source Systems"]
        SQL["Azure SQL Database<br/>(AdventureWorksLT / WWI)"]
        PG["PostgreSQL"]
        MY["MySQL Database"]
        MG["MongoDB Collections"]
    end

    subgraph Security["Key Vault & Metastore"]
        KV["Azure Key Vault<br/>(Credentials & Webhooks)"]
        UC["Unity Catalog<br/>(datawarehouse_poc)"]
    end

    subgraph Orchestration["Orchestrator"]
        ADF["Azure Data Factory (ADF)<br/>• Weekday: Incremental<br/>• Saturday: Full Load"]
    end

    subgraph Compute["Databricks Serverless Compute (Job Cluster)"]
        direction TB
        WHEEL["databricks_poc Python Wheel<br/>(Asset Bundle Job: main-pipeline)"]
        ENG["Main Pipeline Engine<br/>• Reader Factory<br/>• Schema Drift Detector<br/>• Data Quality Evaluator"]
        WHEEL --> ENG
    end

    subgraph Storage["ADLS Gen2 Storage (Delta Lake)"]
        direction TB
        CTL_STORE[("abfss://control@...<br/>• watermark<br/>• table_registry<br/>• source_registry<br/>• table_schema_registry<br/>• pipeline_log<br/>• pipeline_alerts")]
        BRZ_STORE[("abfss://bronze@...<br/>• &lt;table&gt;_&lt;source&gt;<br/>• quarantine")]
    end

    subgraph Monitoring["Operations & Monitoring"]
        VACUUM["Scheduled Vacuum Job<br/>(Daily Off-Peak Sweep)"]
        TEAMS["Microsoft Teams Channel<br/>(Consolidated Run Summary)"]
    end

    SQL -->|sqlserver connector| ENG
    PG -->|JDBC| ENG
    MY -->|mysql-connector-python| ENG
    MG -->|pymongo| ENG

    KV -.->|Fetch Secrets| ENG
    ADF -->|Trigger Job with run_id| WHEEL

    ENG -->|Audit Logs, Watermarks, Drift| CTL_STORE
    ENG -->|Clean Delta Rows| BRZ_STORE
    ENG -->|Quarantined Failed Rows| BRZ_STORE
    ENG -.->|Register Tables| UC

    ENG -->|Last Table Triggers| TEAMS
    VACUUM -->|Enforce 14-Day Retention| BRZ_STORE
    VACUUM -->|Enforce 14-Day Retention| CTL_STORE
```

---

## 🔄 Core Ingestion Pipeline Flow

Every table dispatched by ADF undergoes an identical, hardened 5-step lifecycle:

```mermaid
flowchart TD
    Start(["ADF Triggers Table Task"]) --> MintID["Generate Unique Batch ID<br/>&lt;source_system&gt;_&lt;table&gt;_&lt;ts&gt;_&lt;uuid&gt;"]
    
    MintID --> LookupSource["Lookup Connection Info<br/>(control.source_registry)"]
    LookupSource --> Ingest["Ingest Source Data<br/>• Incremental: WHERE col &gt; watermark<br/>• Full: Read whole table"]
    
    Ingest --> FetchMeta["Query Catalog Metadata<br/>(INFORMATION_SCHEMA.COLUMNS)"]
    FetchMeta --> SchemaDrift{"Schema Drift Check<br/>vs Active Baseline"}
    
    SchemaDrift -->|Breaking Change| DriftFail["Record Pending Change in Schema Registry<br/>Log CRITICAL to pipeline_alerts<br/>Skip Table / Raise Error"]
    
    SchemaDrift -->|Additive Change| DriftAuto["Auto-Promote Baseline<br/>Record INFO to pipeline_alerts"]
    SchemaDrift -->|No Change| DQCheck
    DriftAuto --> DQCheck
    
    DQCheck{"Run Row-Level DQ Checks<br/>(Primary Key &amp; NOT NULL)"}
    
    DQCheck -->|Failed Rows| Quarantine["Write Full Rows to bronze.quarantine<br/>Record WARNING to pipeline_alerts"]
    DQCheck -->|Clean Rows| BronzeWrite["Write to Bronze Delta Table<br/>Name: &lt;table&gt;_&lt;source_system&gt;"]
    Quarantine --> BronzeWrite
    
    BronzeWrite --> UpdateWM["Update Watermark<br/>(MAX timestamp of CLEAN rows only)"]
    UpdateWM --> LogRun["Write Audit Row<br/>to control.pipeline_log"]
    DriftFail --> LogRun
    
    LogRun --> CheckLast{"Is This The Last Table<br/>For This run_id?"}
    CheckLast -->|Yes| TriggerSummary["Trigger run-summary Job<br/>(Sends 1 Consolidated Teams Webhook)"]
    CheckLast -->|No| Finish(["Complete Table Execution"])
    TriggerSummary --> Finish
```

---

## 🏗️ Multi-Source Reader Architecture

Because this pipeline runs on **Databricks Serverless Compute**, cluster-scoped JVM/Maven library installations (such as custom JDBC drivers or Mongo Spark connectors) are not permitted by the runtime. Our ingestion layer uses a dual-engine architecture:

```mermaid
flowchart LR
    subgraph Dispatcher["reader_factory.py"]
        direction TB
        REQ["Incoming Source Request"] --> CheckType{"Check source_type"}
    end

    subgraph NativeSpark["JVM / Pre-bundled Spark Connectors"]
        direction TB
        AZ["azuresql<br/>(GA Spark sqlserver connector)"]
        PG["postgresql<br/>(Pre-bundled Spark org.postgresql.Driver)"]
    end

    subgraph PurePython["Pure Python Drivers + Pandas Bridge"]
        direction TB
        MY["mysql<br/>(mysql-connector-python &rarr; Pandas &rarr; Spark DF)"]
        MO["mongodb<br/>(pymongo &rarr; BSON Flattener &rarr; Pandas &rarr; Spark DF)"]
    end

    CheckType -->|azuresql| AZ
    CheckType -->|postgresql| PG
    CheckType -->|mysql| MY
    CheckType -->|mongodb| MO
```

| Source Type | Connection Technology | Why This Method? |
| :--- | :--- | :--- |
| **`azuresql`** | GA Spark `sqlserver` connector | High throughput, native serverless support, credentials via Key Vault. |
| **`postgresql`** | Spark standard `jdbc` | PostgreSQL JDBC driver is natively pre-bundled in Databricks Serverless runtime. |
| **`mysql`** | `mysql-connector-python` + Pandas | Serverless cannot attach MySQL Connector/J JARs; pure-Python driver avoids JVM restriction. |
| **`mongodb`** | `pymongo` + JSON flattener + Pandas | Pure-Python client flattens ObjectIDs and nested arrays, bypassing JVM connector restrictions. |

---

## 🛡️ Key Architectural Principles & Safeguards

### 1. Robust Schema Drift Governance
- **Problem**: Downstream pipelines break when source schemas change unexpectedly, or worse, changes are swallowed silently during automatic retries.
- **Solution**:
  - Ground-truth metadata (actual nullability, string lengths, and numeric precision) is fetched directly from the source DB catalog via `INFORMATION_SCHEMA.COLUMNS` (bypassing Spark's type-inference quirks).
  - Changes are classified as **Additive** (new column, widening `int` $\to$ `bigint`, expanding varchar) or **Breaking** (dropped column, narrowed size, added `NOT NULL` column, incompatible data type change).
  - **Column-Level Independence**: Every broken column gets its own independent `change_id` in `control.table_schema_registry`. A DBA can approve a harmless change while withholding approval on a breaking one.
  - Baseline schemas are never overwritten on failure, preventing automatic job retries from masking breaking changes.

### 2. High-Watermark Integrity
- The watermark in `control.watermark` is updated **only with the maximum timestamp of rows that passed DQ checks**.
- If records fail validation and enter quarantine, the watermark does not advance past them. When the bad data is fixed at the source, it is guaranteed to be picked up on the next incremental run.

### 3. Serverless-Safe Bronze Writes
- Serverless compute blocks `DataFrame.saveAsTable()` because of internal `PERSIST TABLE` cache restrictions.
- **Our Pattern**:
  1. Write Delta files directly to storage: `.write.format("delta").save("abfss://bronze@.../<table>_<source>")`.
  2. Register in Unity Catalog via metadata DDL: `CREATE TABLE IF NOT EXISTS ... USING DELTA LOCATION '...'`.
  3. Incremental loads use `DeltaTable.forName().merge().withSchemaEvolution()`.

### 4. Zero Table Collisions (`utils/naming.py`)
- When ingesting from multiple sources (e.g. `AdventureWorksLT` and `WWI_Src2`), table names often collide (e.g. both have a `Customer` table).
- Tables and ADLS directories are deterministically formatted as:
  $$\text{Target Table Name} = \mathbf{\text{Table}}\_\mathbf{\text{SourceSystem}}$$
  *Example*: `SalesLT.Customer` from `AdventureWorksLT` $\longrightarrow$ `datawarehouse_poc.bronze.Customer_AdventureWorksLT`.

### 5. Consolidated Teams Notifications
- In high-volume environments (100+ tables), sending an alert per table causes alert fatigue.
- Each table writes its alerts to `control.pipeline_alerts`.
- The final table in the batch automatically detects completion and triggers `run-summary` via the Databricks Jobs API, dispatching **one clean, numbered summary** to Microsoft Teams.

```mermaid
sequenceDiagram
    autonumber
    actor ADF as Azure Data Factory
    participant TabJob as Table Jobs (ForEach)
    participant Alerts as control.pipeline_alerts
    participant Log as control.pipeline_log
    participant SumJob as run-summary Job
    participant Teams as MS Teams Webhook

    ADF->>TabJob: Launch Table Ingestion Tasks (with run_id)
    TabJob->>Alerts: Record warning / drift / quarantine row
    TabJob->>Log: Write task completion status
    TabJob->>Log: Count completed tables for run_id
    Note over TabJob,Log: Table N detects: completed == active_table_count!
    TabJob->>SumJob: Call Databricks Jobs API (run-now)
    SumJob->>Alerts: Query & Deduplicate all alerts for run_id
    SumJob->>Log: Compute Total, Success, Failure counts
    SumJob->>Teams: Post 1 Consolidated Formatted Card
    SumJob->>Alerts: Mark sent = true
```

---

## 📂 Repository Structure

```
databricks-poc/
├── .github/
│   └── workflows/
│       └── deploy.yml              # CI/CD: Runs pytest -> Deploys Databricks Asset Bundle (DAB)
├── databricks.yml                  # Databricks Asset Bundle definition (3 jobs: main, vacuum, summary)
├── pyproject.toml                  # Python package configuration, dependencies & CLI entry points
├── README.md                       # Complete newcomer & operational guidebook (You are here!)
├── notebooks/
│   ├── 00_repos_bootstrap.py       # One-time workspace validation sanity check
│   └── run_pipeline.py             # Thin interactive wrapper around the wheel for ad-hoc debugging
├── scripts/
│   ├── acknowledge_schema_change.py# CLI tool to approve pending breaking schema changes
│   └── migrate_bronze_naming.py    # Safe DEEP CLONE migration utility for Bronze table names
├── sql/
│   ├── create_tables.sql           # Canonical DDL: All 7 control tables, quarantine, and initial seeds
│   └── migration_*.sql             # Incremental migration scripts for schema updates
├── src/
│   └── databricks_poc/             # Main Python wheel package
│       ├── config/
│       │   ├── config.py           # Single source of truth: Table names, paths, Key Vault keys
│       │   └── auth.py             # Key Vault secrets & webhook resolution helper
│       ├── ingestion/
│       │   ├── reader_factory.py   # Multi-source dispatcher (Azure SQL, PG, MySQL, Mongo) + metadata
│       │   ├── ingest_incremental.py# Watermark-filtered ingestion with SQL injection protection
│       │   ├── ingest_full.py      # Full table ingestion
│       │   └── fallback_jdbc.py    # Fallback reader using Unity Catalog Connection
│       ├── jobs/
│       │   └── vacuum_job.py       # Off-peak 14-day retention vacuum sweep
│       ├── pipelines/
│       │   └── main_pipeline.py    # Primary 5-step orchestration engine & self-trigger coordinator
│       ├── scripts/
│       │   └── send_run_summary.py # End-of-run aggregator & Teams message formatter
│       └── utils/
│           ├── batch_id.py         # Human-readable & globally unique batch ID generator
│           ├── dq_checks.py        # Row-level DQ filter & bronze.quarantine writer
│           ├── logger.py           # Appends audit records to control.pipeline_log
│           ├── naming.py           # Standardized Bronze table & path resolution
│           ├── schema_registry.py  # Enterprise schema drift detection & classification engine
│           └── watermark.py        # High-watermark read/upsert operations
└── tests/                          # Automated Pytest suite (runs Delta-free for fast CI)
    ├── conftest.py                 # Spark test fixtures
    ├── test_dq_checks.py           # Data quality assertion tests
    ├── test_ingest_incremental.py  # Ingestion & watermark safety tests
    ├── test_logger.py              # Log writer tests
    ├── test_naming.py              # Naming convention & sanitization tests
    ├── test_schema_registry*.py    # Comprehensive schema drift, category, and approval tests
    └── test_send_run_summary*.py   # Run summary deduplication tests
```

---

## 📊 Metastore & Control Tables Reference

All tables are located in Unity Catalog under `datawarehouse_poc` in external Delta Lake format:

| Catalog & Table Name | Layer | Primary Role |
| :--- | :--- | :--- |
| **`datawarehouse_poc.control.source_registry`** | Control | Stores registered source connections, database types, Key Vault secret names, and ports. |
| **`datawarehouse_poc.control.table_registry`** | Control | Master list of tables to ingest, load types (`incremental` / `full`), watermark columns, merge keys, and active flags. |
| **`datawarehouse_poc.control.watermark`** | Control | High-watermark timestamps per `(source_system, source_table)`. Sentinel is `1900-01-01T00:00:00`. |
| **`datawarehouse_poc.control.table_schema_registry`** | Control | Historical and active schema baselines, change categories, affected columns, and approval statuses. |
| **`datawarehouse_poc.control.pipeline_log`** | Control | Execution audit logs: `run_id`, `batch_id`, table name, status (`SUCCESS`/`FAILED`), rows loaded, and error stack traces. |
| **`datawarehouse_poc.control.pipeline_alerts`** | Control | Staged alerts (`SCHEMA_DRIFT`, `DQ_QUARANTINE`, `FAILURE`, `CHECK_CONSTRAINT`) waiting to be sent in the consolidated Teams summary. |
| **`datawarehouse_poc.control.ingestion_rules`** | Control | Unified rule definitions: per-column domain checks (ENUM, RANGE, NOT_NULL) and source-side row filters (EQ, IN, BETWEEN, SQL, MONGO_JSON). |
| **`datawarehouse_poc.bronze.quarantine`** | Bronze | Dead-letter storage holding full rows that failed DQ checks, serialized as JSON with metadata for inspection. |
| **`datawarehouse_poc.bronze.<table_source>`** | Bronze | Business data Delta tables partitioned by `ingestion_date` (e.g. `Customer_AdventureWorksLT`). |

---

## 🛠️ Operations & Developer Runbook

### 1. Local Setup & Testing

To set up your local development environment:

```bash
# Clone repository
git clone https://github.com/Nandan-k-s-27/incremental-and-full-load-data-ingestion-using-watermark.git
cd incremental-and-full-load-data-ingestion-using-watermark

# Create and activate Python 3.10+ virtual environment
python -m venv .venv
source .venv/bin/activate    # On Windows: .venv\Scripts\activate

# Install with development dependencies
pip install -e ".[dev]"

# Run test suite
pytest tests/
```

> **Note**: CI tests execute with pure PySpark and do not require connection to Azure or live Databricks compute!

---

### 2. Onboarding a New Source System

To register a new source database (e.g. an operational Postgres instance):

```sql
INSERT INTO datawarehouse_poc.control.source_registry
    (source_system, source_type, server_secret_key, database_secret_key,
     username_secret_key, password_secret_key, port, is_active)
VALUES
    ('Operations_PG', 'postgresql',
     'pg-server-host', 'pg-database-name', 'pg-username', 'pg-password', 5432, true);
```
*(Ensure secret names match keys stored in your Azure Key Vault secret scope, e.g. `kv-your-scope-name`, configured in `src/databricks_poc/config/config.py`)*.

> **Configuration Note**: Before deploying to your own Azure Databricks environment, update the placeholder values (`<your-storage-account>`, `<workspace-id>.<region>`, `run_summary_job_id`, and `keyvault_scope`) in `databricks.yml`, `sql/create_tables.sql`, and `src/databricks_poc/config/config.py`.

---

### 3. Onboarding a New Table to the Ingestion Schedule

Add the table into `control.table_registry`:

```sql
INSERT INTO datawarehouse_poc.control.table_registry
    (source_system, source_table, watermark_col, load_type, merge_key, is_active, sla_minutes, notes)
VALUES
    ('Operations_PG', 'public.orders', 'updated_at', 'incremental', 'order_id', true, 30, 'Production Orders');
```

The next scheduled ADF run will automatically pick up this table, create its Bronze Delta table (`orders_Operations_PG`), initialize its schema baseline, and manage its watermark!

---

### 4. Disabling a Source Table (Zero Deployments Required)

If a source table needs to be temporarily paused for maintenance:

```sql
UPDATE datawarehouse_poc.control.table_registry
SET is_active = false,
    last_disabled_ts = current_timestamp(),
    last_disabled_by = current_user(),
    notes = 'Paused for source schema migration'
WHERE source_system = 'AdventureWorksLT' AND source_table = 'SalesLT.Address';
```

---

#### 4b. Three-level kill-switch and source-side filtering

| Level | Where | Effect |
| :--- | :--- | :--- |
| Database | `source_registry.is_active = false` | ADF's lookup skips **every** table of that `source_system`; `get_source_row()` also refuses it as a safety net. |
| Table | `table_registry.is_active = false` | Only that table is skipped. |
| Row | `ingestion_rules` (`rule_scope='ROW'`) | Only matching rows are pulled from the source. All active ROW rules for a table are ANDed. |

```sql
-- only male customers aged 15-40
INSERT INTO datawarehouse_poc.control.ingestion_rules
  (source_system, source_table, rule_scope, column_name, rule_type, rule_value, min_value, max_value, is_active, created_at, created_by, notes)
VALUES
  ('AdventureWorksLT','SalesLT.Customer','ROW','gender','EQ','male',NULL,NULL,true,current_timestamp(),current_user(),NULL),
  ('AdventureWorksLT','SalesLT.Customer','ROW','age','BETWEEN',NULL,15,40,true,current_timestamp(),current_user(),NULL);
```

Row `rule_type`s: `EQ`, `IN` (comma-separated `rule_value`), `BETWEEN` (`min_value`/`max_value`, or `'low,high'` in `rule_value` for dates/strings), plus free-text `SQL` / `MONGO_JSON`. Disable a rule with `is_active = false`.

**Caveat:** changing a row filter does not back-fill. Incremental loads never re-read rows the watermark has passed, and rows already in Bronze that stop matching are not removed. After changing a filter, run a full load (Saturday trigger or manually).

---

### 5. Approving a Breaking Schema Change

When a breaking schema drift alert arrives on Teams (e.g. a dropped column or data type modification), the table is safely skipped and marked as `pending` with a unique `change_id`.

To review pending changes:
```sql
SELECT change_id, source_system, source_table, change_category, affected_column, recorded_at
FROM datawarehouse_poc.control.table_schema_registry
WHERE status = 'pending';
```

Once reviewed and approved, execute the approval script from a Databricks Notebook:

```python
from databricks_poc.utils.schema_registry import acknowledge_schema_change
acknowledge_schema_change(
    spark, 
    source_system="AdventureWorksLT", 
    source_table="SalesLT.ProductCategory", 
    change_id="3f9a1c2e-4b5a-4e8b-8212-9c1234567890"
)
```

Or via CLI:
```bash
python scripts/acknowledge_schema_change.py \
    --source-system "AdventureWorksLT" \
    --source-table "SalesLT.ProductCategory" \
    --change-id "3f9a1c2e-4b5a-4e8b-8212-9c1234567890"
```

The table will immediately resume processing on the next scheduled run.

---

### 6. Running a Table Manually (Interactive Debugging)

To test run a single table in a Databricks notebook without running the full ADF pipeline:

```python
from pyspark.sql import SparkSession
from databricks_poc.pipelines import main_pipeline

spark = SparkSession.builder.getOrCreate()

main_pipeline.run(
    spark=spark,
    source_system="AdventureWorksLT",
    source_table="SalesLT.Customer",
    load_type="incremental",
    merge_key="CustomerID",
    watermark_col="ModifiedDate",
    run_id="202609081200",      # 12-digit numeric run_id format
    active_table_count=1
)
```

---

### 7. Deployment via Databricks Asset Bundles (DABs)

Deployments are automated through GitHub Actions on merge to `main`. To validate or deploy manually:

```bash
# Validate bundle configuration
databricks bundle validate --target dev

# Deploy Python wheel and update Databricks jobs
databricks bundle deploy --target dev

# Manually trigger the pipeline job
databricks bundle run main-pipeline --target dev
```

---

## 📋 Common Troubleshooting FAQ

<details>
<summary><b>Q: Why did a table fail with <code>SchemaChangeError</code>?</b></summary>
<p>A source column was dropped, retyped incompatibly, or added with a <code>NOT NULL</code> constraint without a default. Check <code>control.table_schema_registry</code> where <code>status = 'pending'</code> to inspect the change and acknowledge it via <code>acknowledge_schema_change.py</code>.</p>
</details>

<details>
<summary><b>Q: Where do quarantined rows go and how do I inspect them?</b></summary>
<p>Rows failing row-level DQ checks (such as null merge keys) are saved in <code>datawarehouse_poc.bronze.quarantine</code>. Query them with:</p>
<pre><code class="language-sql">SELECT source_system, source_table, batch_id, quarantined_at, failed_row_json
FROM datawarehouse_poc.bronze.quarantine
ORDER BY quarantined_at DESC LIMIT 50;
</code></pre>
</details>

<details>
<summary><b>Q: Why do Bronze table names look like <code>Customer_AdventureWorksLT</code>?</b></summary>
<p>This avoids cross-source collisions when multiple source databases have tables with the same name. It also sorts tables logically when browsing folders in ADLS Gen2 or Unity Catalog.</p>
</details>

<details>
<summary><b>Q: How does Bronze retention and recovery work?</b></summary>
<p>All Bronze Delta tables maintain a 14-day recovery window (<code>CONFIG["vacuum_retention_hours"] = 336</code>). The scheduled <code>vacuum-retention</code> job runs daily off-peak to clean up files older than 14 days, allowing full point-in-time recovery using Delta Time Travel (<code>RESTORE TABLE ... TO TIMESTAMP AS OF</code>).</p>
</details>

---

## 🤝 Development Guidelines & Best Practices
1. **Never edit files directly in Databricks Repos**; always work through Git feature branches and push through GitHub.
2. **Do not bypass the test suite**; make sure `pytest tests/` passes before submitting pull requests.
3. **Keep configuration centralized**; never hardcode table names, paths, or secret keys outside `src/databricks_poc/config/config.py`.

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).
