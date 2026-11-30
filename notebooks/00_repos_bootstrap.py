# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Repos Bootstrap Sanity Check
# MAGIC
# MAGIC One-time check after connecting Databricks Repos to GitHub
# MAGIC (Guidebook Section 4.4 / 5.1). Confirms the `databricks_poc` package
# MAGIC imports cleanly from the synced repo and that CONFIG resolves as
# MAGIC expected. This notebook is NOT part of the production execution
# MAGIC path — that is the python_wheel_task defined in databricks.yml.

# COMMAND ----------

import sys

# When running from Databricks Repos, the repo root's src/ dir needs to be
# on sys.path if the package has not been pip-installed into the cluster's
# environment yet (e.g. before the first `pip install -e .`).
REPO_SRC_PATH = "/Workspace" + "/".join(__file__.split("/")[:-2]) + "/src"
if REPO_SRC_PATH not in sys.path:
    sys.path.insert(0, REPO_SRC_PATH)

# COMMAND ----------

import databricks_poc
from databricks_poc.config.config import CONFIG

print(f"databricks_poc version: {databricks_poc.__version__}")
print(f"UC catalog:            {CONFIG['uc_catalog']}")
print(f"Bronze schema:         {CONFIG['bronze_db']}")
print(f"Control schema:        {CONFIG['control_db']}")
print(f"Watermark table:       {CONFIG['watermark_table']}")
print(f"Quarantine table:      {CONFIG['quarantine_table']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exit condition
# MAGIC If the cell above printed six lines with no traceback, the Repos
# MAGIC sync + package layout are correct and Phase A (Section 5) is
# MAGIC satisfied for local/interactive purposes. This has no bearing on
# MAGIC the CI/CD `databricks bundle deploy` exit condition, which is
# MAGIC independent of Repos sync entirely.
