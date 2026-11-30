"""
utils/row_filters.py
=====================
Source-side row filtering -- e.g. "only pull rows where log_status =
'FAILED'". Applied DURING extraction, before anything lands in Spark or
Bronze. This is deliberately a separate, much smaller module than
utils/check_constraints.py: check_constraints.py filters AFTER
extraction and quarantines the bad rows (full lineage preserved,
Bronze still sees every row). row_filters.py instead shrinks what is
ever pulled from the source in the first place -- rows that don't
match are never seen by the pipeline at all, so there is no quarantine
trail for them.

Schema of control.ingestion_rules (rule_scope = 'ROW'):

    CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.ingestion_rules (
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

MULTIPLE RULES + STRUCTURED RULES (v10.12): every active ROW rule for
a (source_system, source_table) is now combined with AND (previously
only the first row was read and the rest silently ignored). Besides
free-text 'SQL' / 'MONGO_JSON', three structured rule_types are
supported, each targeting one column via column_name:

    rule_type  column_name  rule_value            min_value / max_value
    ---------  -----------  --------------------  ---------------------
    EQ         gender       male                  --
    IN         gender       male,female           --
    BETWEEN    age          --                    15 / 40   (numeric)
    BETWEEN    order_date   2026-01-01,2026-06-30 --        (non-numeric:
                                                             'low,high')

Structured rules are rendered per source type (SQL WHERE fragment, or a
pymongo query dict), so the same rows work for azuresql / postgresql /
mysql / mongodb. Column names are validated against an identifier
regex; values are quoted/escaped (SQL) or passed as JSON values
(Mongo). Limitations: IN values cannot contain commas, and on mongodb
EQ/IN values are compared as strings -- use MONGO_JSON for typed
matches.

Opt-in and fail-open, same philosophy as
check_constraints._load_active_constraints(): if the control table
doesn't exist yet, or no active row is registered for this
(source_system, source_table), the table is ingested exactly as it was
before this feature existed (full / watermark-only read). A filter
NEVER silently narrows a table unless someone has explicitly
registered and activated it.

filter_expr trust boundary: this is admin-entered control-plane
config, not data pulled from a source row -- same trust level as
table_registry.merge_key / watermark_col, both of which are already
interpolated into query strings elsewhere in this project without a
validation regex. It is NOT run through _safe_watermark_literal()
(that guard exists specifically because watermark values originate
from data, not config).
"""

from __future__ import annotations

import json
import re
from typing import Optional, TypedDict

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG

_STRUCTURED_TYPES = {"EQ", "IN", "BETWEEN"}
_VALID_FILTER_TYPES = {"SQL", "MONGO_JSON"} | _STRUCTURED_TYPES
_COLUMN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?")


class RowFilter(TypedDict):
    filter_type: str   # 'SQL' | 'MONGO_JSON'
    filter_expr: str


def _sql_str(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _num(value: float):
    value = float(value)
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError(f"non-finite numeric bound: {value!r}")
    return int(value) if value.is_integer() else value


def _split_csv(text) -> list:
    return [v.strip() for v in str(text or "").split(",") if v.strip()]


def _bounds(row, where: str):
    """BETWEEN bounds: (lo, hi, is_numeric). min_value/max_value if both
    set, else 'low,high' from rule_value (strings)."""
    lo, hi = row["min_value"], row["max_value"]
    if lo is not None and hi is not None:
        return _num(lo), _num(hi), True
    parts = _split_csv(row["rule_value"])
    if len(parts) != 2:
        raise ValueError(
            f"BETWEEN needs min_value+max_value or rule_value='low,high' for {where}"
        )
    return parts[0], parts[1], False


def _render_sql(row, where: str) -> str:
    rtype = row["filter_type"]
    if rtype == "SQL":
        return row["filter_expr"]
    col = row["column_name"]
    if rtype == "EQ":
        if row["filter_expr"] is None:
            raise ValueError(f"EQ needs rule_value for {where}")
        return f"{col} = {_sql_str(row['filter_expr'])}"
    if rtype == "IN":
        vals = _split_csv(row["filter_expr"])
        if not vals:
            raise ValueError(f"IN needs a non-empty rule_value for {where}")
        return f"{col} IN ({', '.join(_sql_str(v) for v in vals)})"
    lo, hi, numeric = _bounds({**_rowdict(row), "rule_value": row["filter_expr"]}, where)
    lo_s, hi_s = (str(lo), str(hi)) if numeric else (_sql_str(lo), _sql_str(hi))
    return f"{col} BETWEEN {lo_s} AND {hi_s}"


def _render_mongo(row, where: str) -> dict:
    rtype = row["filter_type"]
    if rtype == "MONGO_JSON":
        return json.loads(row["filter_expr"])
    col = row["column_name"]
    if rtype == "EQ":
        if row["filter_expr"] is None:
            raise ValueError(f"EQ needs rule_value for {where}")
        return {col: row["filter_expr"]}
    if rtype == "IN":
        vals = _split_csv(row["filter_expr"])
        if not vals:
            raise ValueError(f"IN needs a non-empty rule_value for {where}")
        return {col: {"$in": vals}}
    lo, hi, _ = _bounds({**_rowdict(row), "rule_value": row["filter_expr"]}, where)
    return {col: {"$gte": lo, "$lte": hi}}


def _rowdict(row) -> dict:
    return {k: row[k] for k in ("min_value", "max_value")}


def get_row_filter(
    spark: SparkSession,
    source_system: str,
    source_table: str,
    source_type: Optional[str] = None,
) -> Optional[RowFilter]:
    """Returns ONE combined filter for (source_system, source_table) --
    all active ROW rules ANDed together -- or None if unregistered /
    inactive / the control table doesn't exist yet.

    Return shape is unchanged: {"filter_type": "SQL"|"MONGO_JSON",
    "filter_expr": str}, so callers only need to pass source_type.
    source_type='mongodb' renders a MONGO_JSON filter; anything else
    renders SQL. If source_type is omitted it is inferred from
    free-text rule types only (structured rules require it).

    Raises ValueError for a malformed registered row (unknown rule_type,
    bad column name, bad JSON, missing value/bounds, or SQL rule on
    mongodb / MONGO_JSON rule on a SQL source) -- a typo in this admin
    table should fail loudly rather than silently ingest the wrong rows.
    """
    if not spark.catalog.tableExists(CONFIG["ingestion_rules_table"]):
        return None

    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    rows = spark.sql(
        f"""
        SELECT rule_type AS filter_type,
               rule_value AS filter_expr,
               column_name,
               min_value,
               max_value
        FROM {CONFIG['ingestion_rules_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND rule_scope = 'ROW'
          AND is_active = true
        """
    ).collect()

    if not rows:
        return None

    where = f"({source_system}, {source_table})"
    types = {r["filter_type"] for r in rows}
    bad = types - _VALID_FILTER_TYPES
    if bad:
        raise ValueError(
            f"ingestion_rules.rule_type={sorted(bad)!r} is not one of "
            f"{sorted(_VALID_FILTER_TYPES)} for {where}"
        )

    if source_type is not None:
        is_mongo = source_type == "mongodb"
    elif types & _STRUCTURED_TYPES:
        raise ValueError(f"source_type is required to render structured rules for {where}")
    elif types == {"MONGO_JSON"}:
        is_mongo = True
    elif "MONGO_JSON" in types:
        raise ValueError(f"MONGO_JSON cannot be combined with SQL rules for {where}")
    else:
        is_mongo = False

    if is_mongo and "SQL" in types:
        raise ValueError(f"rule_type 'SQL' is not valid for a mongodb source {where}")
    if not is_mongo and "MONGO_JSON" in types:
        raise ValueError(f"rule_type 'MONGO_JSON' is not valid for a SQL source {where}")

    for r in rows:
        if r["filter_type"] in _STRUCTURED_TYPES:
            col = r["column_name"]
            if not col or not _COLUMN_RE.fullmatch(col):
                raise ValueError(f"invalid column_name {col!r} for {where}")

    if is_mongo:
        try:
            parts = [_render_mongo(r, where) for r in rows]
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"ingestion_rules.rule_value is not valid JSON for {where}: {exc}"
            ) from exc
        combined = parts[0] if len(parts) == 1 else {"$and": parts}
        return {"filter_type": "MONGO_JSON", "filter_expr": json.dumps(combined)}

    parts = [_render_sql(r, where) for r in rows]
    expr = parts[0] if len(parts) == 1 else " AND ".join(f"({p})" for p in parts)
    return {"filter_type": "SQL", "filter_expr": expr}


def as_mongo_filter_dict(row_filter: RowFilter) -> dict:
    """Parses a MONGO_JSON row filter's filter_expr into a pymongo
    query dict. Raises if called on a 'SQL' filter_type -- callers must
    check filter_type themselves first (mirrors the explicit branching
    already used per source_type in ingest_incremental.py)."""
    if row_filter["filter_type"] != "MONGO_JSON":
        raise ValueError(
            f"as_mongo_filter_dict() requires filter_type='MONGO_JSON', "
            f"got {row_filter['filter_type']!r}"
        )
    return json.loads(row_filter["filter_expr"])
