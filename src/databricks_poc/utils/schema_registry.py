"""
utils/schema_registry.py
=========================
MULTI-SOURCE NAMING FIX (CHANGED): every function in this module that
reads or writes control.table_schema_registry now keys on the
(source_system, source_table) PAIR, not source_table alone. Before this
change, two source systems with a same-named table would silently
share one schema-drift baseline -- a legitimate schema on source A
could be misread as a breaking change against source B's history, or a
breaking change on source B could be masked because source A's schema
happened to match. SchemaChangeError now also carries `source_system`,
and acknowledge_schema_change() requires it as a parameter so the
change_id lookup itself is scoped correctly. See
sql/create_tables.sql's appended multi-source-naming migration block
for the ALTER TABLE + backfill applied to bring an existing
table_schema_registry up to this shape (source_system is additive on
top of the status/change_id/column_metadata_json columns added by
sql/migration_schema_registry_status.sql -- run that one first if it
hasn't been applied yet).

v10.4 (CHANGED): breaking schema changes no longer silently become the
new comparison baseline. Previously, _record_schema() wrote every
classification -- including 'breaking' -- as the row _get_last_schema()
would compare against next time. This meant a breaking change (e.g. a
dropped column) would only fail ONCE: an automatic job-task retry (or
any later re-run) would compare the incoming schema against the
already-updated baseline, see no difference, and silently succeed --
even though nobody ever reviewed or approved the change. Confirmed via
a live test: a dropped column failed on the first attempt, then
succeeded on the Databricks Job's automatic retry, because the retry's
comparison baseline was the post-drop schema the first attempt had
already written.

Fix: table_schema_registry rows now carry a `status`:
    'active'       -- the trusted baseline schema for this table right now
    'pending'      -- a breaking change was detected but not yet reviewed
    'acknowledged' -- NEW (v10.8): a pending row a human has explicitly
                      approved. Kept as a historical audit row -- it is
                      NOT the active baseline itself; see v10.8 note below
                      for why acknowledgment no longer means "this exact
                      row becomes active".
    'superseded'   -- a former 'active' row, replaced by a later one

_get_last_schema() only ever reads status = 'active' rows. A 'breaking'
classification is recorded as 'pending' -- NOT 'active' -- so the old
baseline stays in force and every subsequent run (retry or manual) keeps
failing until a human explicitly runs acknowledge_schema_change() with
the pending row's change_id. 'initial' and 'additive' classifications
still auto-promote to 'active' immediately, exactly as before -- this
change only affects the 'breaking' path.

v10.8 (CHANGED): per-category schema drift + retype directionality.
------------------------------------------------------------------
Two problems, fixed together because they interact:

(1) Retype was always CRITICAL/breaking regardless of direction. An
    unambiguous, lossless WIDENING (e.g. int -> bigint, a DBA-driven
    column widening) was treated identically to a genuinely risky
    retype (e.g. varchar -> int). Fix: _is_safe_widening() classifies
    same-family widenings (integer family, float family, and
    decimal(p,s) precision growth at the same scale) as 'additive'
    instead of 'breaking'. Any narrowing, any cross-family change, any
    decimal scale change, or any type pair not covered by this list
    stays 'breaking'/CRITICAL -- deliberately conservative, matching
    this module's existing fail-open-to-breaking philosophy for every
    other ambiguous case. Details now separate these into "retyped"
    (unsafe, still breaking) and "retyped_widened" (safe, additive).

(2) One change_id covered EVERY breaking condition detected in a run
    for a table, bundled into a single all-or-nothing approve/reject
    unit. Confirmed as a real gap: if a safe widening and a dangerous
    drop land in the same run for the same table, there was no way to
    accept the widening while continuing to withhold approval on the
    drop (or vice versa) -- acknowledging the one change_id accepted
    BOTH as the new baseline. Fix: a 'breaking' classification now
    produces one INDEPENDENT pending row per change CATEGORY --
    REMOVED, RETYPED, ADDED_NOT_NULL, SIZE_DECREASED -- each with its
    own change_id, own severity, own alert line. Acknowledging one
    category's change_id does NOT touch the others: it patches ONLY
    that category's affected columns onto the current active baseline
    (see acknowledge_schema_change()'s docstring for exactly how), and
    the pending row itself moves to 'acknowledged' (a historical audit
    marker), NOT 'active' -- a fresh row carrying the patched schema is
    what actually becomes 'active'. Every other still-open category for
    that table remains pending, independently, until reviewed on its
    own timeline. The table itself is still skipped this run (and every
    run) while ANY category remains open, for the same reasons as
    before: no partial writes against an incompletely-reviewed schema.

    table_schema_registry gains a `change_category` column (NULL for
    'active'/'initial'/'additive' baseline rows -- those represent a
    whole-schema snapshot, not a single category's diff). See
    sql/migration_change_category.sql.

v10.9 (CHANGED): column-level independence, not just category-level.
----------------------------------------------------------------------
Confirmed as a real gap in v10.8: two columns dropped in the SAME run,
both landing in the REMOVED category, still shared ONE change_id --
e.g. an unwanted temp column and a genuinely important column, both
removed by the source in the same run, could only be acknowledged
together. Category-level splitting solved "a safe retype and a risky
drop shouldn't share a change_id" but not "two columns of the SAME
category can carry completely different risk and need independent
review."

Fix: every single AFFECTED COLUMN of every breaking category now gets
its OWN pending row and its OWN change_id -- not one per category.
Two columns removed together produce TWO change_ids (REMOVED/temp_col,
REMOVED/important_col), each independently acknowledgeable. This
applies uniformly across all four categories (REMOVED, RETYPED,
ADDED_NOT_NULL, SIZE_DECREASED) for consistency -- two independently-
risky retypes in one run have the identical problem a shared change_id
would create.

table_schema_registry gains a second new column, `affected_column`
(NULL for whole-schema baseline rows, populated alongside
change_category for every 'pending' row -- the ONE column this
specific pending row is about). See sql/migration_affected_column.sql.

acknowledge_schema_change() is unaffected in its external contract
(still just spark + source_system + source_table + change_id) -- the
patch it applies internally is now scoped to exactly one column
instead of potentially several, which is a simplification of the
v10.8 patch logic, not an added complication.

Rename handling (by design, not a bug): a column rename is
indistinguishable from an unrelated drop+add from a bare schema diff --
there is no metadata anywhere that links the old and new names. This is
treated the same as any other breaking change: classified 'breaking',
blocks the pipeline, and goes through the same acknowledge workflow
(as its own REMOVED + ADDED_NOT_NULL/ADDED categories). No rename-
specific detection is implemented; a human reviewing the notification
is expected to recognize a rename and acknowledge accordingly.

Schema of control.table_schema_registry (v10.9):

    CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.table_schema_registry (
        source_system         STRING NOT NULL,   -- disambiguates source_table
        source_table          STRING NOT NULL,
        schema_json           STRING NOT NULL,   -- StructType.json() snapshot
        recorded_at           TIMESTAMP,
        change_type           STRING,            -- 'initial' | 'additive' | 'breaking'
        status                STRING,            -- 'active' | 'pending' | 'acknowledged' | 'superseded'
        change_id             STRING,            -- unique ID per recorded row
        change_category       STRING,            -- 'REMOVED' | 'RETYPED' |
                                                  --   'ADDED_NOT_NULL' | 'SIZE_DECREASED' | NULL
        affected_column       STRING,            -- NEW (v10.9): the ONE column this
                                                  --   pending row is about; NULL for
                                                  --   whole-schema baseline rows
        column_metadata_json  STRING             -- ground-truth column sizes (v10.7)
    ) USING DELTA
    LOCATION 'abfss://control@<your-storage-account>.dfs.core.windows.net/table_schema_registry';

    -- See migration_schema_registry_status.sql, sql/create_tables.sql's
    -- multi-source-naming block, sql/migration_change_category.sql
    -- (v10.8), and sql/migration_affected_column.sql (v10.9) for the
    -- ALTER TABLE statements that brought an existing table up to this
    -- shape, in that order.
"""

from __future__ import annotations

import json
import re
import uuid as uuid_module
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from databricks_poc.config.config import CONFIG

# {"added": [...], "removed": [...], "retyped": [(name, old_type, new_type), ...]}
ChangeDetails = dict

# Categories that produce their own independent pending row / change_id
# when the overall classification is 'breaking'. Order here is also the
# order items are listed in for a given table/run.
BREAKING_CATEGORIES = ("REMOVED", "RETYPED", "ADDED_NOT_NULL", "SIZE_DECREASED")

_SEVERITY_RANK = {"CRITICAL": 3, "WARNING": 2, "INFO": 1}


def _empty_change_details() -> ChangeDetails:
    """CHANGED (v10.9, new): shared factory for an all-empty
    ChangeDetails dict, used whenever a caller needs a details object
    scoped to ONE column/category rather than the full classification
    -- every other key stays empty so _describe_details() and the
    danger-note helpers (which all guard on `.get(...)` truthiness)
    naturally render only the relevant line."""
    return {
        "added": [], "added_nullable": [], "added_not_null": [],
        "removed": [], "retyped": [], "retyped_widened": [],
        "size_increased": [], "size_decreased": [],
    }


class SchemaChangeError(Exception):
    """Raised when an incoming source schema is incompatible with the
    last-recorded ACTIVE schema for that (source_system, source_table)
    pair.

    CHANGED (v10.8): carries `changes` -- a LIST of independently
    acknowledgeable change records, one per breaking category detected
    this run, instead of a single change_id/details pair.

    CHANGED (v10.9): each item in `changes` is now scoped to ONE
    AFFECTED COLUMN, not a whole category. Two columns removed in the
    same run produce TWO items (both category="REMOVED", different
    "column"), each with its own change_id -- confirmed as a real gap
    in v10.8 that a temp/throwaway column and a genuinely important
    column, both dropped in the same run, could otherwise only be
    acknowledged together. Each item is a dict shaped:
        {"category": str, "column": str, "severity": str, "change_id": str, "details": ChangeDetails}
    `self.severity` is the HIGHEST severity across all items (so
    pipeline_log/alerting can still sort/prioritize this row overall),
    but each item's own severity is what actually gets used when
    main_pipeline.py records one alert per item.

    CHANGED (multi-source naming fix): carries `source_system` alongside
    `source_table`, both appear in the message header, so a [Schema
    Drift] alert or pipeline_log.error_message is unambiguous when
    multiple sources are registered."""

    def __init__(self, source_system: str, source_table: str, changes: list[dict]):
        self.source_system = source_system
        self.source_table = source_table
        self.changes = changes
        self.severity = max(
            (c["severity"] for c in changes), key=lambda s: _SEVERITY_RANK.get(s, 0)
        )

        sections = []
        for c in changes:
            details = c["details"]
            summary = _describe_details(details)
            danger = _retype_danger_note(details)
            nn_danger = _added_not_null_danger_note(details)
            size_danger = _size_decreased_danger_note(details)
            part = f"[{c['severity']}] {c['category']} ({c['column']}): {summary}."
            if danger:
                part += f" {danger}"
            if nn_danger:
                part += f" {nn_danger}"
            if size_danger:
                part += f" {size_danger}"
            part += f" change_id={c['change_id']}."
            sections.append(part)

        message = (
            f"Breaking schema change(s) detected for '{source_system}.{source_table}' "
            f"-- {len(changes)} independent item(s), each needs its own "
            "acknowledge_schema_change() call:\n"
            + "\n".join(sections)
            + "\nThis table will keep failing on every run until EVERY change_id "
            "above has been acknowledged (acknowledging one does not affect the "
            "others, even another column in the same category). See "
            "control.table_schema_registry for the full before/after schema "
            "snapshots."
        )
        super().__init__(message)


class NoPendingSchemaChangeError(Exception):
    """Raised by acknowledge_schema_change() when the given change_id
    does not match any 'pending' row for that table -- e.g. a typo, an
    already-acknowledged change_id, or a table with no pending change
    at all."""


def _get_last_schema_and_metadata(
    spark: SparkSession, source_system: str, source_table: str
) -> tuple[StructType | None, dict]:
    """CHANGED (v10.7): renamed from _get_last_schema() and extended to
    also return the last-recorded column_metadata_json (ground-truth
    column sizes at the time that baseline was written), needed for
    size-drift comparison -- you can't tell whether a column grew or
    shrank from a single point-in-time read, so the prior size has to
    come from storage, not from a fresh source query. Returns (None, {})
    if no active row exists at all. Returns (schema, {}) if an active
    row exists but predates the v10.7 migration (column_metadata_json
    is NULL for it) -- size-drift comparison then fails open (no
    signal) for every column, same philosophy as every other ground-
    truth gap in this module.

    CHANGED (multi-source naming fix): keyed on (source_system,
    source_table), not source_table alone -- otherwise two sources with
    a same-named table would compare against each other's baseline.

    Only considers status = 'active' rows. A 'pending' row (an
    unacknowledged breaking change) is invisible here -- the old active
    schema (and its recorded metadata) remains the comparison baseline
    until acknowledged."""
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    df = spark.sql(
        f"""
        SELECT schema_json, column_metadata_json
        FROM {CONFIG['schema_registry_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND status = 'active'
        ORDER BY recorded_at DESC
        LIMIT 1
        """
    )
    row = df.collect()
    if not row:
        return None, {}
    schema = StructType.fromJson(json.loads(row[0]["schema_json"]))
    metadata_json = row[0]["column_metadata_json"]
    column_metadata = json.loads(metadata_json) if metadata_json else {}
    return schema, column_metadata


def _record_schema(
    spark: SparkSession,
    source_system: str,
    source_table: str,
    schema: StructType,
    change_type: str,
    status: str,
    column_metadata: dict | None = None,
    change_category: str | None = None,
    affected_column: str | None = None,
) -> str:
    """CHANGED: takes an explicit `status` ('active' or 'pending')
    instead of always writing the row as the new baseline. Generates and
    returns a change_id so the caller can reference this exact row
    later (e.g. for acknowledgment).

    CHANGED (v10.7): also persists `column_metadata` (ground-truth
    char_max_length / numeric_precision / numeric_scale per column,
    from reader_factory.get_column_metadata()) as column_metadata_json,
    so a FUTURE run can diff against it for size drift.

    CHANGED (v10.8): also persists `change_category` -- NULL for
    'active'/'initial'/'additive' whole-schema baseline rows, one of
    BREAKING_CATEGORIES for a 'pending' row representing a breaking
    change.

    CHANGED (v10.9): also persists `affected_column` -- NULL for
    whole-schema baseline rows, the single column name a 'pending' row
    is about (every pending row is now scoped to exactly one column,
    not a whole category -- see module docstring's v10.9 section).

    CHANGED (multi-source naming fix): also persists `source_system`
    alongside `source_table`, so this row is scoped to the right
    source's schema history."""
    change_id = str(uuid_module.uuid4())
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_json = json.dumps(schema.jsonValue()).replace("'", "''")
    safe_metadata_json = json.dumps(column_metadata or {}).replace("'", "''")
    category_sql = f"'{change_category}'" if change_category else "NULL"
    if affected_column:
        safe_column = affected_column.replace("'", "''")
        column_sql = f"'{safe_column}'"
    else:
        column_sql = "NULL"
    spark.sql(
        f"""
        INSERT INTO {CONFIG['schema_registry_table']}
            (source_system, source_table, schema_json, recorded_at, change_type, status,
             change_id, change_category, affected_column, column_metadata_json)
        VALUES (
            '{safe_system}',
            '{safe_table}',
            '{safe_json}',
            current_timestamp(),
            '{change_type}',
            '{status}',
            '{change_id}',
            {category_sql},
            {column_sql},
            '{safe_metadata_json}'
        )
        """
    )
    return change_id


def _supersede_active_rows(spark: SparkSession, source_system: str, source_table: str) -> None:
    """Marks any current 'active' row(s) for this (source_system,
    source_table) pair as 'superseded'. Called both when a new
    additive/initial schema is promoted and when a pending breaking
    change is acknowledged, so exactly one 'active' row exists per
    (source_system, source_table) at any time.

    CHANGED (multi-source naming fix): keyed on (source_system,
    source_table), not source_table alone."""
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    spark.sql(
        f"""
        UPDATE {CONFIG['schema_registry_table']}
        SET status = 'superseded'
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND status = 'active'
        """
    )


def _normalize_char_length(value):
    """CHANGED (v10.7.1, bugfix): SQL Server reports
    CHARACTER_MAXIMUM_LENGTH = -1 for VARCHAR(MAX) / NVARCHAR(MAX) --
    not a real length, a sentinel meaning "unbounded". A plain numeric
    comparison (new_len > old_len) would see VARCHAR(50) -> VARCHAR(MAX)
    as -1 > 50 == False and misclassify an unambiguous WIDENING as a
    shrink. This maps the -1 sentinel to +inf so ordinary comparison
    operators do the right thing: anything -> MAX is always a growth,
    MAX -> anything bounded is always a shrink. Leaves None (unknown --
    no INFORMATION_SCHEMA value returned) and any real length untouched.

    CHANGED (v10.7.2): -1 is no longer SQL-Server-specific. Postgres
    genuinely has no numeric sentinel of its own (it reports NULL for
    unbounded text/varchar) -- reader_factory.get_column_metadata()'s
    postgresql branch normalizes that case to this SAME -1 value at
    query time (only for actual character/text columns, not for
    unrelated NULLs on non-character columns), so this one function
    handles "unbounded" consistently regardless of source_type."""
    if value == -1:
        return float("inf")
    return value


def _format_size_display(data_type: str | None, meta: dict) -> str:
    """CHANGED (v10.7.4, new): builds a human-readable 'varchar(50)' /
    'decimal(10,2)' string from ground-truth metadata, for use in
    schema-drift notifications. Without this, an alert saying "Size
    increased: test1" tells a data engineer THAT something changed but
    not WHAT it changed from/to or what type it even is -- exactly the
    gap flagged 2026-09-03. Falls back to a bare type name (or "column")
    if no size signal is present, rather than raising on unexpected
    metadata shapes."""
    dt = (data_type or "column").lower()
    char_len = meta.get("char_max_length")
    if char_len is not None:
        display_len = "MAX" if char_len == -1 else str(char_len)
        return f"{dt}({display_len})"
    prec = meta.get("numeric_precision")
    scale = meta.get("numeric_scale")
    if prec is not None:
        if scale is not None:
            return f"{dt}({prec},{scale})"
        return f"{dt}({prec})"
    return dt


def _compare_column_sizes(
    common_columns: set, old_column_metadata: dict | None, new_column_metadata: dict | None
) -> tuple[list, list]:
    """CHANGED (v10.7, new): compares ground-truth char_max_length, then
    numeric_precision, then numeric_scale, for columns present in both
    old and new schemas. Checked in that order, first-differing-signal-
    wins per column -- a DECIMAL(10,2) -> DECIMAL(10,4) change (same
    precision, larger scale) needs the scale check specifically or it's
    invisible; without it only precision/length changes would be seen.
    Only fires when BOTH sides have a real value for that signal --
    missing metadata on either side (pre-migration baseline, lookup
    failure, a source_type with no size concept) means "no signal", not
    "no change": fails open, same as every other ground-truth gap in
    this module.

    CHANGED (v10.7.1, bugfix): char_max_length is compared via
    _normalize_char_length() first, so VARCHAR(n) -> VARCHAR(MAX) (and
    vice versa) classify correctly instead of being inverted by the -1
    sentinel -- see that function's docstring.

    CHANGED (v10.7.4): each entry is now (name, old_display, new_display)
    -- e.g. ("test1", "varchar(20)", "varchar(50)") -- instead of just
    the bare column name, using _format_size_display() and the
    "data_type" field reader_factory.get_column_metadata() now also
    returns. A data engineer reviewing an alert needs to see the actual
    before/after, not just that *something* about the size changed.

    Returns (size_increased, size_decreased), both sorted lists of
    (name, old_display, new_display) tuples."""
    increased, decreased = [], []
    if not old_column_metadata or not new_column_metadata:
        return increased, decreased
    for name in common_columns:
        old_meta = old_column_metadata.get(name)
        new_meta = new_column_metadata.get(name)
        if not old_meta or not new_meta:
            continue

        # CHANGED (v10.7.6, bugfix): a column reaching this comparison
        # has already been confirmed same-type on both sides (anything
        # actually retyped is excluded from `common` before this runs),
        # so if one side's stored data_type is missing -- e.g. an OLD
        # baseline recorded before v10.7.4 added "data_type" to the
        # metadata shape at all -- the OTHER side's data_type is a safe,
        # correct stand-in, not a guess. Without this, a stale baseline
        # missing the field fell through to _format_size_display()'s
        # generic "column" fallback, producing a confusing display like
        # "test1 (column(50)->varchar(10))" -- confirmed live 2026-09-03.
        data_type = new_meta.get("data_type") or old_meta.get("data_type")
        old_display = _format_size_display(data_type, old_meta)
        new_display = _format_size_display(data_type, new_meta)

        old_len = _normalize_char_length(old_meta.get("char_max_length"))
        new_len = _normalize_char_length(new_meta.get("char_max_length"))
        if old_len is not None and new_len is not None and old_len != new_len:
            entry = (name, old_display, new_display)
            (increased if new_len > old_len else decreased).append(entry)
            continue

        old_prec = old_meta.get("numeric_precision")
        new_prec = new_meta.get("numeric_precision")
        if old_prec is not None and new_prec is not None and old_prec != new_prec:
            entry = (name, old_display, new_display)
            (increased if new_prec > old_prec else decreased).append(entry)
            continue

        # DECIMAL(10,2) -> DECIMAL(10,4) has identical precision but a
        # larger scale (more fractional digits) -- a real size change
        # precision alone can't see. Scale increase is additive (existing
        # values still fit, more room for decimals going forward); scale
        # decrease is breaking (future writes lose fractional precision
        # relative to what the column used to allow).
        old_scale = old_meta.get("numeric_scale")
        new_scale = new_meta.get("numeric_scale")
        if old_scale is not None and new_scale is not None and old_scale != new_scale:
            entry = (name, old_display, new_display)
            (increased if new_scale > old_scale else decreased).append(entry)
    return sorted(increased), sorted(decreased)


# CHANGED (v10.8, new): same-family widening ladders used by
# _is_safe_widening() below. Order matters -- index position is the
# ladder rank, ascending only counts as widening.
_INTEGER_WIDENING_ORDER = ["tinyint", "smallint", "int", "bigint"]
_FLOAT_WIDENING_ORDER = ["float", "double"]
_DECIMAL_RE = re.compile(r"decimal\((\d+),\s*(\d+)\)")


def _is_safe_widening(old_type: str, new_type: str) -> bool:
    """CHANGED (v10.8, new): decides whether a retype is a provably
    safe, lossless WIDENING rather than a risky retype that needs human
    review. Deliberately conservative -- only same-family widenings with
    no possible loss of existing values are treated as safe:
      - integer family, ascending only: tinyint -> smallint -> int -> bigint
      - floating family, ascending only: float -> double
      - decimal(p,s) -> decimal(p2,s): identical scale, larger precision

    Anything else -- any narrowing, any cross-family change (e.g.
    int -> double, int -> string), any decimal SCALE change, and any
    type not covered above (date/timestamp/boolean/binary/etc.) -- is
    NOT treated as safe: it stays a breaking, CRITICAL retype requiring
    acknowledge_schema_change(). This mirrors the existing fail-open-
    to-breaking philosophy used throughout this module for every other
    ambiguous case -- when genuinely unsure, block and let a human
    decide rather than guess."""
    old_type = old_type.lower().strip()
    new_type = new_type.lower().strip()

    if old_type in _INTEGER_WIDENING_ORDER and new_type in _INTEGER_WIDENING_ORDER:
        return _INTEGER_WIDENING_ORDER.index(new_type) > _INTEGER_WIDENING_ORDER.index(old_type)

    if old_type in _FLOAT_WIDENING_ORDER and new_type in _FLOAT_WIDENING_ORDER:
        return _FLOAT_WIDENING_ORDER.index(new_type) > _FLOAT_WIDENING_ORDER.index(old_type)

    old_decimal = _DECIMAL_RE.fullmatch(old_type)
    new_decimal = _DECIMAL_RE.fullmatch(new_type)
    if old_decimal and new_decimal:
        old_prec, old_scale = int(old_decimal.group(1)), int(old_decimal.group(2))
        new_prec, new_scale = int(new_decimal.group(1)), int(new_decimal.group(2))
        return new_scale == old_scale and new_prec > old_prec

    return False


def _classify(
    old: StructType,
    new: StructType,
    nullability_override: dict | None = None,
    old_column_metadata: dict | None = None,
    new_column_metadata: dict | None = None,
) -> tuple[str, ChangeDetails]:
    """CHANGED (v10.5): added columns are no longer treated as uniformly
    'additive'. A newly-added column that the source marks NOT NULL is
    classified 'breaking' instead -- every row already sitting in Bronze
    was written before this column existed, so it will read back NULL
    for a column the source system guarantees is never null. That is a
    genuine contract violation (not just a cosmetic gap), so it goes
    through the same pending/acknowledge review gate as a drop or a
    retype, rather than auto-promoting to 'active' unreviewed. A
    nullable added column is unaffected -- still 'additive', still
    auto-promotes, since NULL-for-old-rows is the expected, harmless
    behavior there.

    CHANGED (v10.6): `nullability_override` is ground-truth nullability
    from the source's own catalog metadata (reader_factory.
    get_column_nullability()), NOT from df.schema. Confirmed 2026-09-02
    that the GA sqlserver connector reports nullable=True on df.schema
    for a real NOT NULL column regardless of read path ("dbtable" or
    "query") -- so df.schema.nullable alone is unreliable for this
    check. When a column name is present in the override map, its value
    wins; any column NOT present (lookup failure, mongodb, a caller that
    didn't pass an override at all) falls back to df.schema's reported
    nullable -- i.e. fails open to 'nullable', matching pre-v10.5
    behavior rather than blocking the pipeline on a metadata gap.

    CHANGED (v10.7): `old_column_metadata` / `new_column_metadata` are
    ground-truth column sizes (char_max_length / numeric_precision),
    also from reader_factory.get_column_metadata() -- confirmed
    2026-09-02 that the same connector reports a plain StringType()
    with NO length for VARCHAR columns regardless of source size, so
    dataType.simpleString() alone cannot detect a size change in either
    direction. A column present in both schemas whose size GREW is
    additive; whose size SHRANK is breaking (source has tightened a
    constraint -- existing consumers assuming the old, wider bound may
    now be surprised). Fails open (no signal, same as every ground-
    truth gap here) when either side's metadata is missing for that
    column.

    CHANGED (v10.8): retyped columns are now split into "retyped"
    (unsafe -- stays breaking/CRITICAL) and "retyped_widened" (a
    provably safe, lossless widening per _is_safe_widening() -- treated
    as additive, auto-promotes, no acknowledgment needed). Both are
    excluded from the size-comparison `common` set, same rationale as
    before: a column whose TYPE changed at all has its size change (if
    any) folded into the retype decision, not reported separately.
    """
    old_fields = {f.name: f.dataType.simpleString() for f in old.fields}
    new_fields = {f.name: f.dataType.simpleString() for f in new.fields}
    new_nullable = {f.name: f.nullable for f in new.fields}

    if nullability_override:
        for name, is_nullable in nullability_override.items():
            if name in new_nullable:
                new_nullable[name] = is_nullable

    removed = sorted(set(old_fields) - set(new_fields))
    retyped_all = sorted(
        name
        for name in old_fields
        if name in new_fields and old_fields[name] != new_fields[name]
    )
    # CHANGED (v10.8): split by direction -- see _is_safe_widening().
    retyped = [name for name in retyped_all if not _is_safe_widening(old_fields[name], new_fields[name])]
    retyped_widened = [name for name in retyped_all if _is_safe_widening(old_fields[name], new_fields[name])]
    added = sorted(set(new_fields) - set(old_fields))

    # CHANGED (v10.5): split added columns by nullability of the NEW field.
    added_not_null = sorted(name for name in added if not new_nullable[name])
    added_nullable = sorted(name for name in added if new_nullable[name])

    # CHANGED (v10.7): size comparison only makes sense for columns that
    # exist on both sides AND aren't already retyped (safe or unsafe) --
    # a retyped column's size, if any, is secondary to the type change
    # itself and already drives the classification on its own.
    common = (set(old_fields) & set(new_fields)) - set(retyped_all)
    size_increased, size_decreased = _compare_column_sizes(
        common, old_column_metadata, new_column_metadata
    )

    details: ChangeDetails = {
        "added": added,
        "added_nullable": added_nullable,
        "added_not_null": added_not_null,
        "removed": removed,
        "retyped": [(name, old_fields[name], new_fields[name]) for name in retyped],
        "retyped_widened": [(name, old_fields[name], new_fields[name]) for name in retyped_widened],
        "size_increased": size_increased,
        "size_decreased": size_decreased,
    }

    if removed or retyped or added_not_null or size_decreased:
        return "breaking", details
    if added or size_increased or retyped_widened:
        return "additive", details
    return "unchanged", details


def _describe_details(details: ChangeDetails) -> str:
    parts = []
    # CHANGED (v10.5): report the NOT NULL subset separately so a reviewer
    # can immediately see which added columns are the reason this is
    # 'breaking' rather than a harmless additive change.
    if details.get("added_not_null"):
        parts.append("Added (NOT NULL): " + ", ".join(details["added_not_null"]))
    if details.get("added_nullable"):
        parts.append("Added (nullable): " + ", ".join(details["added_nullable"]))
    elif details.get("added") and not details.get("added_not_null"):
        # Fallback for callers/tests that only populate 'added' (e.g. the
        # 'initial' snapshot path), keeps old phrasing intact.
        parts.append("Added: " + ", ".join(details["added"]))
    if details.get("removed"):
        parts.append("Removed: " + ", ".join(details["removed"]))
    if details.get("retyped"):
        retyped_str = ", ".join(
            f"{name} ({old}->{new})" for name, old, new in details["retyped"]
        )
        parts.append("Retyped: " + retyped_str)
    # CHANGED (v10.8): safe widenings get their own, non-alarming line --
    # distinct from the (still-breaking) "Retyped:" line above.
    if details.get("retyped_widened"):
        widened_str = ", ".join(
            f"{name} ({old}->{new})" for name, old, new in details["retyped_widened"]
        )
        parts.append("Retyped (widened, safe): " + widened_str)
    # CHANGED (v10.7): report size changes separately, same pattern as
    # added_not_null above -- a reviewer should see growth vs. shrink
    # distinctly, not lumped into one ambiguous "size changed" bucket.
    # CHANGED (v10.7.4): each entry is (name, old_display, new_display) --
    # show the actual before/after (e.g. "test1 (varchar(20)->varchar(50))")
    # instead of just the column name.
    if details.get("size_increased"):
        s = ", ".join(f"{name} ({old}->{new})" for name, old, new in details["size_increased"])
        parts.append("Size increased: " + s)
    if details.get("size_decreased"):
        s = ", ".join(f"{name} ({old}->{new})" for name, old, new in details["size_decreased"])
        parts.append("Size decreased: " + s)
    return "; ".join(parts) if parts else "no column differences"


def _severity_for(change_type: str, details: ChangeDetails) -> str:
    """CHANGED (new): severity is derived from the actual change shape,
    not just change_type -- a 'breaking' classification covers both
    column removal and column retyping, which carry meaningfully
    different risk levels. A retype is escalated to CRITICAL because it
    risks silent data loss/write failure against Bronze (see
    _retype_danger_note), not just a query-breaking missing column.

    CHANGED (v10.8): details["retyped"] now only ever contains UNSAFE
    retypes (safe widenings live in "retyped_widened" and never reach
    the 'breaking' path at all), so this check is unaffected by the
    directionality split and continues to mean exactly what it always
    meant: "a genuinely risky retype is present"."""
    if change_type == "additive":
        return "INFO"
    if change_type == "breaking":
        # CHANGED (v10.5): retype stays the worst case (silent data
        # loss/write-failure risk against already-typed Bronze data).
        # A NOT NULL addition, a plain removal, and (v10.7) a size
        # decrease are all WARNING -- each is "review before this
        # becomes the new baseline", none corrupts data already
        # sitting in Bronze the way a retype can.
        return "CRITICAL" if details.get("retyped") else "WARNING"
    return "INFO"


def _severity_for_category(category: str) -> str:
    """CHANGED (v10.8, new): per-item severity, used when a 'breaking'
    classification is split into independent change records. Mirrors
    _severity_for()'s existing risk ranking exactly -- RETYPED (unsafe
    only, by construction) is CRITICAL; everything else that can ever
    reach the breaking path is WARNING. Unaffected by the v10.9 move to
    column-level granularity -- severity is still a function of
    category, not of which specific column is affected."""
    return "CRITICAL" if category == "RETYPED" else "WARNING"


def _individual_breaking_items(details: ChangeDetails) -> list[tuple[str, str]]:
    """CHANGED (v10.9, new): flattens the full classification into a
    list of (category, column_name) pairs -- ONE entry per individual
    affected column, not one per category. This is the core of the
    v10.9 fix: two columns removed in the same run produce two entries
    here (("REMOVED", "temp_col"), ("REMOVED", "important_col")), so
    diff_and_classify() mints two independent pending rows/change_ids
    instead of one bundled REMOVED row covering both."""
    items: list[tuple[str, str]] = []
    for name in details.get("removed", []):
        items.append(("REMOVED", name))
    for name, _old, _new in details.get("retyped", []):
        items.append(("RETYPED", name))
    for name in details.get("added_not_null", []):
        items.append(("ADDED_NOT_NULL", name))
    for name, _old, _new in details.get("size_decreased", []):
        items.append(("SIZE_DECREASED", name))
    return items


def _single_column_details(details: ChangeDetails, category: str, column_name: str) -> ChangeDetails:
    """CHANGED (v10.9, new; replaces v10.8's _details_for_category()):
    extracts a ChangeDetails dict scoped to exactly ONE column within
    one category, so each independent alert/change record only
    describes ITS OWN column -- a REMOVED alert for "temp_col" shouldn't
    also print "important_col" just because both were removed in the
    same run. All other keys are present but empty, so
    _describe_details()/_retype_danger_note()/etc. naturally render
    only the relevant single-column line."""
    result = _empty_change_details()
    if category == "REMOVED":
        result["removed"] = [column_name]
    elif category == "RETYPED":
        result["retyped"] = [t for t in details.get("retyped", []) if t[0] == column_name]
    elif category == "ADDED_NOT_NULL":
        result["added_not_null"] = [column_name]
    elif category == "SIZE_DECREASED":
        result["size_decreased"] = [t for t in details.get("size_decreased", []) if t[0] == column_name]
    return result


def _category_has_column(details: ChangeDetails, category: str, column_name: str) -> bool:
    """CHANGED (v10.9, new; replaces v10.8's _category_column_names()):
    true if `column_name` is STILL an open issue for `category` in this
    (freshly recomputed) classification. Used by
    acknowledge_schema_change() to check, at acknowledgment time,
    whether this specific column's issue is still outstanding (it may
    have been resolved on the source side since detection) before
    patching it into the baseline."""
    if category == "REMOVED":
        return column_name in details.get("removed", [])
    if category == "RETYPED":
        return column_name in [n for n, _, _ in details.get("retyped", [])]
    if category == "ADDED_NOT_NULL":
        return column_name in details.get("added_not_null", [])
    if category == "SIZE_DECREASED":
        return column_name in [n for n, _, _ in details.get("size_decreased", [])]
    return False


def _retype_danger_note(details: ChangeDetails) -> str:
    """CHANGED (new): a retyped column is a materially different risk
    than a removed column. Bronze already has this column written under
    its OLD type (e.g. STRING). The next MERGE/overwrite will bring in
    data under the NEW type (e.g. INT) -- Delta may implicitly cast,
    error, or silently coerce/null values that don't convert cleanly,
    depending on schema-evolution settings and whether the write is an
    incremental MERGE or a full overwriteSchema=true reload. This is a
    real data-loss/write-failure vector, not just "the pipeline paused
    for review" -- so it gets an explicit, separate warning rather than
    being folded into the same generic 'breaking' language as a removed
    column. Returns '' if no columns were retyped (i.e. a pure removal).

    CHANGED (v10.8): only ever sees UNSAFE retypes now (details["retyped"]
    no longer contains safe widenings), so this note continues to fire
    only for genuinely risky retypes, unchanged in substance."""
    if not details.get("retyped"):
        return ""
    lines = []
    for name, old, new in details["retyped"]:
        lines.append(
            f"⚠️ DANGER: '{name}' changed type from {old} to {new}. Bronze "
            f"currently stores this column as {old}. Acknowledging this "
            "change without first checking existing Bronze values for "
            "this column may cause the next write to fail or to silently "
            "coerce/null incompatible values. Review Bronze data for this "
            "column before acknowledging."
        )
    return "\n".join(lines)


def _added_not_null_danger_note(details: ChangeDetails) -> str:
    """CHANGED (v10.5, new): explains why a NOT NULL added column blocks
    the pipeline instead of auto-promoting like a nullable add would.
    Every row already written to Bronze predates this column's
    existence, so it will read back NULL there -- even though the
    source system guarantees the column is never null going forward.
    That's a real contract gap for anyone consuming Bronze under the
    assumption 'NOT NULL means NOT NULL'. Returns '' if there is no
    NOT NULL addition (i.e. all added columns are nullable)."""
    if not details.get("added_not_null"):
        return ""
    cols = ", ".join(details["added_not_null"])
    return (
        f"⚠️ '{cols}' was added by the source as NOT NULL, but every row "
        f"already in Bronze was written before this column existed and "
        f"will read back NULL for it. Consider whether historical rows "
        f"need a backfill (or a documented 'NULL = predates this column' "
        f"convention) before acknowledging."
    )


def _size_decreased_danger_note(details: ChangeDetails) -> str:
    """CHANGED (v10.7, new): explains why a shrunk column size blocks the
    pipeline. Unlike a retype, Bronze's own storage isn't directly at
    risk (Delta/Spark strings/decimals aren't length-enforced the way
    the source's VARCHAR(n)/DECIMAL(p,s) is) -- the real risk is that
    the source has tightened a constraint downstream consumers may be
    assuming the old, wider bound for (validation rules, Silver/Gold
    casting, a UI form field sized off the old max). Returns '' if no
    column shrank.

    CHANGED (v10.7.4): shows the actual before/after size (e.g.
    "test1 (varchar(50)->varchar(10))"), not just the column name."""
    if not details.get("size_decreased"):
        return ""
    cols = ", ".join(f"{name} ({old}->{new})" for name, old, new in details["size_decreased"])
    return (
        f"⚠️ '{cols}' had its size reduced at the source. Bronze itself "
        f"isn't at risk of truncation (Delta doesn't enforce the "
        f"source's length/precision), but any downstream consumer "
        f"assuming the old, wider bound may now be surprised. Review "
        f"before acknowledging."
    )


def format_schema_notification(
    source_system: str,
    source_table: str,
    change_type: str,
    details: ChangeDetails,
    pipeline_status: str,
    change_id: str | None = None,
    category: str | None = None,
    column: str | None = None,
) -> str:
    """Shared formatter for schema-drift webhook messages, used for both
    'additive' and 'breaking' cases.

    CHANGED: message now leads with a severity tag -- INFO (additive),
    WARNING (breaking: column removed), or CRITICAL (breaking: column
    retyped) -- and, for a retyped column specifically, includes an
    explicit danger note about Bronze type-compatibility risk (see
    _retype_danger_note). `change_id`, when provided, is appended so the
    Teams message alone carries everything needed to call
    acknowledge_schema_change() -- no separate SQL lookup required.

    CHANGED (multi-source naming fix): header now includes source_system
    alongside source_table (e.g. "AdventureWorksLT.SalesLT.Customer") so
    the Teams message is unambiguous when multiple sources are
    registered -- previously this printed source_table alone, which is
    exactly the string that can collide across sources.

    CHANGED (v10.8): accepts an optional `category` (e.g. "REMOVED",
    "RETYPED"). When provided, the header shows it.

    CHANGED (v10.9): also accepts an optional `column`. When both
    `category` and `column` are provided, the header shows
    "CATEGORY (column)" -- e.g. "AdventureWorksLT.SalesLT.Address —
    REMOVED (important_column) — BREAKING" -- so a Teams message for a
    multi-column run is unambiguous about which SPECIFIC column this
    one item and change_id is about, not just which category. Omitted
    for the additive/whole-schema path, which is not column-scoped."""
    severity = _severity_for(change_type, details)
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    if category and column:
        header = f"[Schema Drift] {source_system}.{source_table} — {category} ({column}) ({change_type.upper()})\n"
    elif category:
        header = f"[Schema Drift] {source_system}.{source_table} — {category} ({change_type.upper()})\n"
    else:
        header = f"[Schema Drift] {source_system}.{source_table} — {change_type.upper()}\n"

    message = header + f"{_describe_details(details)}"

    danger = _retype_danger_note(details)
    if danger:
        message += f"\n{danger}"

    # CHANGED (v10.5): surface the NOT-NULL-addition danger note the same
    # way the retype danger note is surfaced above.
    nn_danger = _added_not_null_danger_note(details)
    if nn_danger:
        message += f"\n{nn_danger}"

    # CHANGED (v10.7): surface the size-decrease danger note the same way.
    size_danger = _size_decreased_danger_note(details)
    if size_danger:
        message += f"\n{size_danger}"

    message += f"\nPipeline status: {pipeline_status}\nDetected: {ts}"

    if change_id:
        message += f"\nchange_id: {change_id} (needed to acknowledge)"

    return message


def _backfill_column_metadata_if_missing(
    spark: SparkSession, source_system: str, source_table: str, column_metadata: dict | None
) -> None:
    """CHANGED (v10.7.3, new): the 'unchanged' path never calls
    _record_schema() -- by design, nothing happened, so it shouldn't
    create a new audit row or change_id. But that means a table whose
    active baseline predates the v10.7 migration (column_metadata_json
    IS NULL) would never get its size ground truth populated through
    ordinary steady-state runs -- there'd be no baseline to compare a
    FUTURE real size change against, forever, until some unrelated
    schema event happened to force a fresh _record_schema() call for
    that table. Confirmed as a real, not hypothetical, gap: any table
    ingested at least once before this migration ran (i.e. essentially
    every table already in production) hits this exact path.

    This backfills column_metadata_json IN PLACE on the existing active
    row -- a one-time enrichment via UPDATE, not a new row, so it
    doesn't bloat table_schema_registry or manufacture fake change
    history. Safe to call unconditionally on every 'unchanged' run:
    the WHERE clause only matches while column_metadata_json is still
    NULL, so it's a no-op on every call after the first.

    CHANGED (multi-source naming fix): keyed on (source_system,
    source_table), not source_table alone."""
    if not column_metadata:
        return
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_metadata_json = json.dumps(column_metadata).replace("'", "''")
    spark.sql(
        f"""
        UPDATE {CONFIG['schema_registry_table']}
        SET column_metadata_json = '{safe_metadata_json}'
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND status = 'active'
          AND column_metadata_json IS NULL
        """
    )


def _get_matching_pending_change_id(
    spark: SparkSession, source_system: str, source_table: str, new_schema: StructType,
    category: str, column_name: str,
) -> str | None:
    """CHANGED (v10.7.5, new): returns the change_id of an existing
    'pending' row for this (source_system, source_table) pair whose
    recorded schema_json exactly matches `new_schema`, if one exists.

    CHANGED (v10.8): scoped by `category` -- each breaking category is
    tracked independently.

    CHANGED (v10.9): scoped by `column_name` as well -- each individual
    AFFECTED COLUMN is now tracked as its own independent pending row
    (see module docstring's v10.9 section), so a retry of the SAME
    underlying change for the SAME column must reuse that column's own
    change_id, not accidentally match a different column's pending row
    in the same category.

    CHANGED (multi-source naming fix): keyed on (source_system,
    source_table), not source_table alone.

    Why this exists: confirmed 2026-09-03 that a Databricks job-task
    retry (Original -> Retry 1st -> Retry 2nd, all one job run) causes
    diff_and_classify() to run fresh on every attempt. Since
    _get_last_schema_and_metadata() only reads 'active' rows, a
    'pending' row from a PRIOR attempt in the same retry sequence is
    invisible to it -- so every retry re-detects the identical breaking
    change and, without this check, would mint a brand-new pending row
    with a brand-new change_id every time. Observed live: 3 attempts of
    the same underlying VARCHAR shrink produced 2+ distinct change_ids
    in Teams alerts for what is conceptually ONE unacknowledged change,
    forcing a data engineer to guess which change_id is 'the' one to
    acknowledge.

    This reuses the existing pending row's change_id instead of
    minting a new one when the schema is identical to what's already
    sitting there unacknowledged -- collapsing N retries of the same
    change into one audit row, one change_id, one thing to acknowledge."""
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_category = category.replace("'", "''")
    safe_column = column_name.replace("'", "''")
    df = spark.sql(
        f"""
        SELECT schema_json, change_id
        FROM {CONFIG['schema_registry_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND status = 'pending'
          AND change_category = '{safe_category}'
          AND affected_column = '{safe_column}'
        ORDER BY recorded_at DESC
        LIMIT 1
        """
    )
    row = df.collect()
    if not row:
        return None
    if row[0]["schema_json"] == json.dumps(new_schema.jsonValue()):
        return row[0]["change_id"]
    return None


def diff_and_classify(
    spark: SparkSession,
    source_system: str,
    source_table: str,
    new_schema: StructType,
    nullability_override: dict | None = None,
    column_size_metadata: dict | None = None,
) -> tuple[str, ChangeDetails]:
    """Compare `new_schema` against the last-recorded ACTIVE schema for
    the (source_system, source_table) pair, record the result, and
    return (change_type, details).

    CHANGED (multi-source naming fix): `source_system` is now a required
    parameter, threaded through to every helper below, so the schema
    baseline is scoped per-source, not just per-table-name.

    CHANGED (v10.6): accepts `nullability_override` (from reader_factory.
    get_column_nullability()) and passes it straight through to
    _classify() -- see that function's docstring for why df.schema's own
    nullable flag can't be trusted for the NOT NULL breaking-change
    check on its own.

    CHANGED (v10.7): accepts `column_size_metadata` (ground-truth
    char_max_length / numeric_precision / numeric_scale for the CURRENT
    read, from reader_factory.get_column_metadata()). The prior run's
    equivalent is pulled from storage via
    _get_last_schema_and_metadata() below, so the caller only needs to
    supply the current side. Both sides get passed to _classify() for
    the size-drift check, and the current side gets persisted via
    _record_schema() so a FUTURE run has something to diff against.

    CHANGED (v10.4): a 'breaking' classification is recorded with
    status = 'pending', NOT 'active'. The old active schema remains the
    comparison baseline, so this table keeps failing on every subsequent
    run -- including automatic job-task retries -- until a human calls
    acknowledge_schema_change() with a change_id from the raised
    SchemaChangeError.

    CHANGED (v10.8): a 'breaking' classification no longer raises with
    ONE change_id covering everything. It records one independent
    pending row per breaking CATEGORY present.

    CHANGED (v10.9): granularity moved one level further, to the
    individual AFFECTED COLUMN -- one independent pending row per
    (category, column) pair, not per category. Two columns removed in
    the same run now get two independent change_ids, not one. See
    module docstring's v10.9 section and SchemaChangeError's docstring
    for the full rationale. 'initial' and 'additive' are unaffected:
    they still auto-promote to 'active' immediately as a single
    whole-schema row.
    """
    last_schema, last_column_metadata = _get_last_schema_and_metadata(
        spark, source_system, source_table
    )

    if last_schema is None:
        _record_schema(
            spark, source_system, source_table, new_schema, "initial", status="active",
            column_metadata=column_size_metadata,
        )
        return "initial", _empty_change_details()

    change_type, details = _classify(
        last_schema, new_schema, nullability_override,
        last_column_metadata, column_size_metadata,
    )

    if change_type == "unchanged":
        # CHANGED (v10.7.3): opportunistically backfill size ground truth
        # onto the existing active row if it's missing -- see
        # _backfill_column_metadata_if_missing() docstring for why this
        # can't wait for the next real schema change.
        _backfill_column_metadata_if_missing(spark, source_system, source_table, column_size_metadata)
        return "unchanged", details

    if change_type == "breaking":
        # CHANGED (v10.9): one independent pending row + change_id per
        # AFFECTED COLUMN, not per category and not per table. Two
        # columns dropped together, or two columns retyped unsafely
        # together, each get their own change_id.
        changes = []
        for category, column_name in _individual_breaking_items(details):
            change_id = _get_matching_pending_change_id(
                spark, source_system, source_table, new_schema, category, column_name
            )
            if change_id is None:
                # The active row (last_schema) is left untouched, so it
                # remains the comparison baseline for every future run
                # until THIS column's pending row is acknowledged.
                change_id = _record_schema(
                    spark, source_system, source_table, new_schema, change_type, status="pending",
                    column_metadata=column_size_metadata, change_category=category,
                    affected_column=column_name,
                )
            changes.append({
                "category": category,
                "column": column_name,
                "severity": _severity_for_category(category),
                "change_id": change_id,
                "details": _single_column_details(details, category, column_name),
            })
        raise SchemaChangeError(source_system, source_table, changes)

    # additive: auto-promote to active immediately, same as before. This
    # also covers safe retype widenings (v10.8) -- they were classified
    # 'additive' by _classify(), so they ride along here with no
    # acknowledgment step, exactly like a nullable column add.
    # Supersede the prior active row first so exactly one active row
    # exists per (source_system, source_table).
    _supersede_active_rows(spark, source_system, source_table)
    _record_schema(
        spark, source_system, source_table, new_schema, change_type, status="active",
        column_metadata=column_size_metadata,
    )
    return "additive", details


def _apply_category_patch(active_schema: StructType, pending_schema: StructType, category: str, column_name: str) -> StructType:
    """CHANGED (v10.8, new; v10.9: simplified to a single column): builds
    the NEW active schema by applying ONLY one column's change from
    `pending_schema` onto `active_schema`, leaving every other column --
    including any OTHER still-open (unacknowledged) column or
    category -- exactly as it is in the current active baseline. This
    is the mechanism that lets acknowledging one column's issue NOT
    silently also accept a different, still-pending column's issue,
    even within the same category (e.g. two separately-reviewed column
    removals).

    - REMOVED: drop `column_name` from the active schema.
    - RETYPED / ADDED_NOT_NULL: take that column's field definition
      FROM `pending_schema` (the actual incoming schema recorded at
      detection time -- avoids having to re-parse a type name string
      back into a Spark DataType) and use it in place of (RETYPED) or
      in addition to (ADDED_NOT_NULL) the active schema's fields.
    - SIZE_DECREASED: no StructType field change (Spark's StructType
      doesn't carry length/precision for STRING columns) -- the actual
      size ground truth lives in column_metadata_json and is handled by
      _apply_category_metadata_patch() instead."""
    pending_fields = {f.name: f for f in pending_schema.fields}

    if category == "REMOVED":
        return StructType([f for f in active_schema.fields if f.name != column_name])

    if category in ("RETYPED", "ADDED_NOT_NULL"):
        if column_name not in pending_fields:
            return active_schema
        new_fields = []
        replaced = False
        for f in active_schema.fields:
            if f.name == column_name:
                new_fields.append(pending_fields[column_name])
                replaced = True
            else:
                new_fields.append(f)
        if not replaced:
            # ADDED_NOT_NULL: brand new column, not in active yet.
            new_fields.append(pending_fields[column_name])
        return StructType(new_fields)

    # SIZE_DECREASED (or any unrecognized category): schema shape unchanged.
    return active_schema


def _apply_category_metadata_patch(active_metadata: dict, pending_metadata: dict, category: str, column_name: str) -> dict:
    """CHANGED (v10.8, new; v10.9: simplified to a single column):
    companion to _apply_category_patch() for column_metadata_json
    (ground-truth sizes). REMOVED drops the column's size entry
    entirely; every other category overwrites just that column's size
    entry with what was recorded at detection time in the pending row."""
    new_metadata = dict(active_metadata or {})
    if category == "REMOVED":
        new_metadata.pop(column_name, None)
        return new_metadata
    pending_metadata = pending_metadata or {}
    if column_name in pending_metadata:
        new_metadata[column_name] = pending_metadata[column_name]
    return new_metadata


def acknowledge_schema_change(
    spark: SparkSession, source_system: str, source_table: str, change_id: str
) -> None:
    """CHANGED (v10.8): acknowledgment is PER-CATEGORY and PATCH-based,
    not whole-row promotion.

    CHANGED (v10.9): acknowledgment is now scoped to exactly ONE
    AFFECTED COLUMN, not a whole category. Confirmed as a necessary
    further split: two columns in the SAME category (e.g. an unwanted
    temp column and a genuinely important column, both dropped in the
    same run) previously shared one change_id under v10.8 and could
    only be acknowledged together. Now every column gets its own
    pending row and its own change_id, so acknowledging the temp
    column's drop has zero effect on the important column's -- still-
    pending -- drop.

    1. Look up the 'pending' row for this exact change_id -- this tells
       us its `change_category`, `affected_column`, and the full
       incoming schema/column metadata that was recorded when it was
       detected.
    2. Re-diff that recorded schema against the CURRENT active baseline
       (not the baseline as it was at detection time -- it may have
       already moved if a DIFFERENT column/category for this same
       table was acknowledged first). This confirms whether THIS
       specific column's issue is still genuinely outstanding right
       now.
    3. Patch ONLY that one column onto the current active
       schema/metadata (_apply_category_patch /
       _apply_category_metadata_patch) -- every other column, including
       any still-open OTHER column (even in the same category), is
       left exactly as-is.
    4. Supersede the current active row and insert a NEW row carrying
       the patched schema as the new 'active' baseline.
    5. Mark the acknowledged pending row's status as 'acknowledged' --
       a historical audit record, not the baseline itself (a fresh row
       from step 4 is).

    Every OTHER still-open column/category for this table is completely
    unaffected by this call -- it remains 'pending' under its own
    change_id, on its own review timeline, exactly as it was.

    CHANGED (multi-source naming fix): `source_system` is a required
    parameter and part of every lookup below -- prevents an engineer
    acknowledging a change for one source from accidentally matching a
    pending row belonging to a different source with the same
    source_table string.

    Raises NoPendingSchemaChangeError if (source_system, source_table,
    change_id) doesn't match a 'pending' row -- e.g. wrong ID, already
    acknowledged, or nothing pending at all. This is intentionally
    strict: silently doing nothing on a bad change_id would be
    confusing for whoever is running this by hand."""
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_change_id = change_id.replace("'", "''")

    rows = spark.sql(
        f"""
        SELECT schema_json, change_category, affected_column, column_metadata_json
        FROM {CONFIG['schema_registry_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND change_id = '{safe_change_id}'
          AND status = 'pending'
        """
    ).collect()

    if not rows:
        raise NoPendingSchemaChangeError(
            f"No pending schema change found for source_system='{source_system}' "
            f"source_table='{source_table}' with change_id='{change_id}'. It may "
            "already be acknowledged, belong to a different source/table, or the "
            "change_id may be incorrect."
        )

    pending_row = rows[0]
    category = pending_row["change_category"]
    column_name = pending_row["affected_column"]
    pending_schema = StructType.fromJson(json.loads(pending_row["schema_json"]))
    pending_metadata_json = pending_row["column_metadata_json"]
    pending_metadata = json.loads(pending_metadata_json) if pending_metadata_json else {}

    active_schema, active_metadata = _get_last_schema_and_metadata(spark, source_system, source_table)
    if active_schema is None:
        # Defensive: shouldn't happen in practice (a pending row implies
        # a prior active baseline existed to diff against), but fail
        # loudly rather than silently promoting an unreviewed schema.
        raise NoPendingSchemaChangeError(
            f"No active baseline found for source_system='{source_system}' "
            f"source_table='{source_table}' -- cannot apply a column patch "
            "with nothing to patch onto."
        )

    # Re-diff against the CURRENT active baseline (may have moved since
    # this pending row was recorded, if a different column/category for
    # this same table was acknowledged first) to confirm THIS specific
    # column's issue is still outstanding.
    _, fresh_details = _classify(active_schema, pending_schema, None, active_metadata, pending_metadata)

    if not _category_has_column(fresh_details, category, column_name):
        # The source has since reverted this specific column's issue on
        # its own (e.g. the dropped column came back) -- nothing left
        # to patch. Mark this pending row resolved rather than leaving
        # it dangling forever.
        spark.sql(
            f"""
            UPDATE {CONFIG['schema_registry_table']}
            SET status = 'acknowledged'
            WHERE source_system = '{safe_system}'
              AND source_table = '{safe_table}'
              AND change_id = '{safe_change_id}'
            """
        )
        return

    patched_schema = _apply_category_patch(active_schema, pending_schema, category, column_name)
    patched_metadata = _apply_category_metadata_patch(active_metadata, pending_metadata, category, column_name)

    _supersede_active_rows(spark, source_system, source_table)
    _record_schema(
        spark, source_system, source_table, patched_schema, "breaking", status="active",
        column_metadata=patched_metadata,
    )

    spark.sql(
        f"""
        UPDATE {CONFIG['schema_registry_table']}
        SET status = 'acknowledged'
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
          AND change_id = '{safe_change_id}'
        """
    )