"""
config/auth.py
===============
Unchanged since Version 9.0 (per v10.0 Addendum, Section 6.2). The
connector swap from Preview JDBC to the GA "sqlserver" connector does not
touch this module — get_secret() is exactly what the new
sql_server_user_secret_key / sql_server_password_secret_key CONFIG
entries resolve through.

All secrets are resolved from the Databricks secret scope backed by Azure
Key Vault (CONFIG["keyvault_scope"] = "databricks-kv-scope"). Nothing in
this codebase should read a credential from an environment variable, a
notebook widget, or a hardcoded string.
"""

from __future__ import annotations

from functools import lru_cache

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG


@lru_cache(maxsize=1)
def get_dbutils():
    """Return the notebook-scope `dbutils` object.

    Works both inside a Databricks notebook/job (where IPython's user_ns
    already has `dbutils` injected) and, best-effort, outside of one by
    constructing it via DBUtils(spark). Cached because dbutils resolution
    involves a small amount of overhead and is safe to reuse for the life
    of the process/task.
    """
    try:
        # Available automatically inside Databricks notebooks/jobs.
        return dbutils  # type: ignore[name-defined]  # noqa: F821
    except NameError:
        pass

    try:
        from pyspark.dbutils import DBUtils  # type: ignore

        spark = SparkSession.builder.getOrCreate()
        return DBUtils(spark)
    except Exception as exc:  # pragma: no cover - environment dependent
        raise RuntimeError(
            "Unable to resolve dbutils. This code must run inside a "
            "Databricks notebook or job context, or provide a test double "
            "for get_dbutils() when running under pytest."
        ) from exc


def get_secret(spark: SparkSession, secret_key: str) -> str:
    """Resolve a single secret from the Key Vault-backed secret scope.

    Parameters
    ----------
    spark : SparkSession
        Unused directly (kept for signature symmetry / testability with
        the ingestion readers, which always have a SparkSession on hand)
        but reserved in case future secret-resolution strategies need it.
    secret_key : str
        The secret name inside CONFIG["keyvault_scope"], e.g. "jdbc-user".
    """
    du = get_dbutils()
    return du.secrets.get(scope=CONFIG["keyvault_scope"], key=secret_key)


def get_webhook_url(spark: SparkSession) -> str:
    """Convenience wrapper for the alert-notification webhook secret."""
    return get_secret(spark, CONFIG["notify_webhook_secret_key"])
