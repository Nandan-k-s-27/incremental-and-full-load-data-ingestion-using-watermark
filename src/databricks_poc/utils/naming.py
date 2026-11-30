"""
utils/naming.py
================
v2 (CHANGED): naming convention flipped from
"{source_system}__{schema}__{table}" to "{table}_{source_system}" --
schema is now dropped entirely, everywhere, not just when absent.

Why this changed (both reasons are storage-browsing/consistency
decisions, not correctness fixes -- the original schema-first version
already fully solved the cross-source collision problem):

  1. Table-name-first sorting: with source_system first, ADLS/Unity
     Catalog's alphabetical listing groups all of one source's tables
     together (e.g. every AdventureWorksLT table clusters under "A").
     With table-name-first, browsing for a specific table (e.g.
     "Customer") groups all sources' versions of that table together
     instead (Customer_AdventureWorksLT, Customer_POC_MySQL, ...),
     which is the more common lookup pattern when scanning a container
     with many source systems.
  2. Schema consistency: the schema-included version already treated
     schema as optional (MongoDB/MySQL have no schema concept), which
     meant the identifier's shape genuinely differed source-to-source
     (3 segments for azuresql/postgresql, 2 for mongodb/mysql). Dropping
     schema everywhere makes every identifier the same 2-part shape
     regardless of source type.

Uniqueness still holds the same way it always did: source_system is
always present and always disambiguates two sources with a same-named
table. What's now UNPROTECTED (and wasn't before) is two DIFFERENT
SCHEMAS within the SAME source_system both having a table with the
same name -- e.g. hypothetically "SalesLT.Customer" and
"Sales2.Customer" under "AdventureWorksLT" would both collide into
"Customer_AdventureWorksLT". Confirmed against the current
table_registry that no such collision exists today (every schema
within each registered source has distinct table names) -- but this is
a real, reintroduced tradeoff, not a false alarm, if a second schema
with an overlapping table name is ever added to an existing source.

Delimiters: single underscore ("_"), per explicit design decision,
even though several example source_system values already contain
underscores themselves ("WWI_Src2", "Sample_Mfg", "Sample_Retail_Ops")
-- e.g. bronze_identifier("WWI_Src2", "Sales.WWI_Customers") produces
"WWI_Customers_WWI_Src2", which is NOT unambiguously splittable back
into (table, source_system) by a naive rsplit("_", 1) in the general
case. Nothing in this codebase currently parses a Bronze identifier
back apart into its components, so this is not a functional bug today
-- flagged here so it isn't rediscovered as a mystery later if that
ever changes.

Examples:
    ("AdventureWorksLT", "SalesLT.Customer")     -> "Customer_AdventureWorksLT"
    ("WWI_Src2", "Sales.WWI_Customers")          -> "WWI_Customers_WWI_Src2"
    ("Sample_Mfg", "production.fabric_rolls")    -> "fabric_rolls_Sample_Mfg"
    ("Sample_Retail_Ops", "pos_transactions")    -> "pos_transactions_Sample_Retail_Ops"
    ("POC_MySQL", "poc_mysql.mysql_product")     -> "mysql_product_POC_MySQL"
"""

from __future__ import annotations

from databricks_poc.config.config import CONFIG

_DELIM = "_"


def _sanitize(part: str) -> str:
    """Defensive cleanup only. source_system/table values come from
    source_registry / table_registry (control-plane data entered by an
    engineer), not free-text user input -- but a stray space or dash
    should not silently produce an invalid Unity Catalog identifier or
    an unexpected ADLS folder name."""
    cleaned = "".join(ch if (ch.isalnum() or ch == "_") else "_" for ch in part.strip())
    return cleaned or "unknown"


def bronze_identifier(source_system: str, source_table: str) -> str:
    """The disambiguated Bronze identifier for one (source_system,
    source_table) pair -- used as BOTH the Unity Catalog table name
    (single segment, under datawarehouse_poc.bronze) and the ADLS folder name
    under CONFIG['bronze_path'].

    CHANGED: schema is now discarded unconditionally (not just when
    absent) -- only the final segment of source_table (the table name
    itself) is used, regardless of source_type. See module docstring
    for the full convention and rationale.
    """
    _, _, table = source_table.rpartition(".")
    return f"{_sanitize(table)}{_DELIM}{_sanitize(source_system)}"


def bronze_table_name(source_system: str, source_table: str) -> str:
    """Fully catalog-qualified Bronze table name, e.g.
    'datawarehouse_poc.bronze.Customer_AdventureWorksLT'."""
    return (
        f"{CONFIG['uc_catalog']}.{CONFIG['bronze_db']}."
        f"{bronze_identifier(source_system, source_table)}"
    )


def bronze_location(source_system: str, source_table: str) -> str:
    """External Delta LOCATION for this Bronze table, under
    CONFIG['bronze_path']."""
    return (
        CONFIG["bronze_path"].rstrip("/")
        + "/"
        + bronze_identifier(source_system, source_table)
    )