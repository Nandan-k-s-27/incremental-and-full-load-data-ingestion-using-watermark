"""
databricks_poc
===============

Production-grade Azure Databricks Data Warehouse POC package.

Architecture: Serverless Databricks + Unity Catalog, orchestrated by Azure
Data Factory, ingesting AdventureWorksLT (Azure SQL Database) into a Bronze
Delta layer on ADLS Gen2 via the GA Apache Spark "sqlserver" connector.

See /docs (Implementation Guidebook + v10.0 Addendum) for the full design
rationale behind every module in this package.
"""

__version__ = "10.0.1"
