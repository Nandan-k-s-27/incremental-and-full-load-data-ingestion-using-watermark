from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from databricks_poc.utils.schema_registry import _classify


def test_classify_unchanged_schema():
    old = StructType(
        [StructField("id", IntegerType()), StructField("name", StringType())]
    )
    new = StructType(
        [StructField("id", IntegerType()), StructField("name", StringType())]
    )
    # CHANGED: _classify() now returns (change_type, details) instead of a
    # bare string. Unpack both and assert on change_type; details should be
    # empty across the board for a genuinely unchanged schema.
    change_type, details = _classify(old, new)
    assert change_type == "unchanged"
    # CHANGED (v10.5): details now also carries added_nullable /
    # added_not_null (both empty here, since nothing was added).
    # CHANGED (v10.8): details also carries retyped_widened (empty here)
    # -- see _is_safe_widening()/retype directionality in schema_registry.py.
    assert details == {
        "added": [],
        "added_nullable": [],
        "added_not_null": [],
        "removed": [],
        "retyped": [],
        "retyped_widened": [],
        "size_increased": [],
        "size_decreased": [],
    }


def test_classify_additive_new_nullable_column():
    # CHANGED (v10.5): renamed from test_classify_additive_new_column to be
    # explicit that this covers the NULLABLE-add case specifically -- see
    # test_classify_breaking_new_not_null_column below for the NOT NULL case.
    old = StructType([StructField("id", IntegerType())])
    new = StructType(
        [
            StructField("id", IntegerType()),
            StructField("email", StringType(), nullable=True),
        ]
    )
    change_type, details = _classify(old, new)
    assert change_type == "additive"
    assert details["added"] == ["email"]
    assert details["added_nullable"] == ["email"]
    assert details["added_not_null"] == []
    assert details["removed"] == []
    assert details["retyped"] == []


def test_classify_breaking_new_not_null_column():
    # NEW (v10.5): a column added by the source as NOT NULL must be
    # 'breaking', not 'additive' -- every row already in Bronze predates
    # this column and would silently read back NULL for a column the
    # source guarantees is never null.
    old = StructType([StructField("id", IntegerType())])
    new = StructType(
        [
            StructField("id", IntegerType()),
            StructField("signup_source", StringType(), nullable=False),
        ]
    )
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["added"] == ["signup_source"]
    assert details["added_not_null"] == ["signup_source"]
    assert details["added_nullable"] == []
    assert details["removed"] == []
    assert details["retyped"] == []


def test_classify_nullability_override_wins_over_schema():
    # NEW (v10.6): the GA sqlserver connector was confirmed (2026-09-02)
    # to report nullable=True on df.schema for a real NOT NULL source
    # column, regardless of read path ("dbtable" or "query"). So a
    # ground-truth override from INFORMATION_SCHEMA.COLUMNS must win
    # over whatever df.schema itself claims.
    old = StructType([StructField("id", IntegerType())])
    new = StructType(
        [
            StructField("id", IntegerType()),
            # df.schema wrongly reports nullable=True here.
            StructField("warranty_months", IntegerType(), nullable=True),
        ]
    )
    change_type, details = _classify(
        old, new, nullability_override={"warranty_months": False}
    )
    assert change_type == "breaking"
    assert details["added_not_null"] == ["warranty_months"]


def test_classify_nullability_override_missing_column_fails_open():
    # NEW (v10.6): a column not covered by the override map (metadata
    # lookup failure, mongodb, partial coverage) must fall back to
    # df.schema's reported nullable -- fail open to 'nullable', not
    # block the pipeline.
    old = StructType([StructField("id", IntegerType())])
    new = StructType(
        [
            StructField("id", IntegerType()),
            StructField("email", StringType(), nullable=True),
        ]
    )
    change_type, details = _classify(
        old, new, nullability_override={"some_other_column": False}
    )
    assert change_type == "additive"
    assert details["added_nullable"] == ["email"]


def test_classify_no_override_falls_back_to_schema():
    # NEW (v10.6): passing no override at all (default None) preserves
    # the v10.5 behavior exactly -- trusts df.schema.nullable.
    old = StructType([StructField("id", IntegerType())])
    new = StructType(
        [
            StructField("id", IntegerType()),
            StructField("signup_source", StringType(), nullable=False),
        ]
    )
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["added_not_null"] == ["signup_source"]


def test_classify_mixed_nullable_and_not_null_additions():
    # NEW (v10.5): if a source adds both a nullable and a NOT NULL column
    # in the same run, the whole change is 'breaking' -- the NOT NULL
    # addition alone is enough to require review, and both are reported
    # in details so a reviewer sees the full picture, not just the
    # column that tripped the classification.
    old = StructType([StructField("id", IntegerType())])
    new = StructType(
        [
            StructField("id", IntegerType()),
            StructField("notes", StringType(), nullable=True),
            StructField("signup_source", StringType(), nullable=False),
        ]
    )
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["added"] == ["notes", "signup_source"]
    assert details["added_nullable"] == ["notes"]
    assert details["added_not_null"] == ["signup_source"]


def test_classify_breaking_column_removed():
    old = StructType(
        [StructField("id", IntegerType()), StructField("name", StringType())]
    )
    new = StructType([StructField("id", IntegerType())])
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["removed"] == ["name"]
    assert details["added"] == []
    assert details["retyped"] == []


def test_classify_breaking_column_retyped():
    old = StructType([StructField("id", IntegerType())])
    new = StructType([StructField("id", StringType())])
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["retyped"] == [("id", "int", "string")]
    assert details["added"] == []
    assert details["removed"] == []


def test_classify_integer_widening_is_additive():
    """NEW (v10.8): a same-family, ascending-only integer widening
    (int -> bigint) is a provably lossless change -- every existing
    value still fits under the wider type -- so it's classified
    'additive', not 'breaking'. Lands in retyped_widened, not retyped."""
    old = StructType([StructField("id", IntegerType()), StructField("count", IntegerType())])
    new = StructType([StructField("id", IntegerType()), StructField("count", LongType())])
    change_type, details = _classify(old, new)
    assert change_type == "additive"
    assert details["retyped"] == []
    assert details["retyped_widened"] == [("count", "int", "bigint")]


def test_classify_integer_narrowing_is_still_breaking():
    """NEW (v10.8): the SAME integer family, but the wrong direction
    (bigint -> int) can genuinely lose data (a bigint value that no
    longer fits in an int) -- must stay 'breaking', not be swept up by
    the widening allowance just because it's the same family."""
    old = StructType([StructField("count", LongType())])
    new = StructType([StructField("count", IntegerType())])
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["retyped"] == [("count", "bigint", "int")]
    assert details["retyped_widened"] == []


def test_classify_float_widening_is_additive():
    """NEW (v10.8): float -> double is the floating-point equivalent of
    the integer widening case above -- additive, not breaking."""
    old = StructType([StructField("ratio", FloatType())])
    new = StructType([StructField("ratio", DoubleType())])
    change_type, details = _classify(old, new)
    assert change_type == "additive"
    assert details["retyped_widened"] == [("ratio", "float", "double")]


def test_classify_decimal_precision_widening_same_scale_is_additive():
    """NEW (v10.8): decimal(10,2) -> decimal(12,2) -- same scale, larger
    precision -- is a lossless widening (more room for integer digits,
    fractional precision unchanged). Additive."""
    old = StructType([StructField("amount", DecimalType(10, 2))])
    new = StructType([StructField("amount", DecimalType(12, 2))])
    change_type, details = _classify(old, new)
    assert change_type == "additive"
    assert details["retyped_widened"] == [("amount", "decimal(10,2)", "decimal(12,2)")]


def test_classify_decimal_scale_change_is_still_breaking():
    """NEW (v10.8): decimal(10,2) -> decimal(10,4) changes SCALE, not
    just precision -- existing values' fractional representation
    shifts, so this is deliberately NOT covered by the safe-widening
    allowance and stays 'breaking', even though precision is unchanged."""
    old = StructType([StructField("amount", DecimalType(10, 2))])
    new = StructType([StructField("amount", DecimalType(10, 4))])
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["retyped"] == [("amount", "decimal(10,2)", "decimal(10,4)")]
    assert details["retyped_widened"] == []


def test_classify_cross_family_retype_is_still_breaking():
    """NEW (v10.8): int -> double is technically a "widening" in a loose
    sense, but crosses numeric families and can lose precision for very
    large bigint-range values represented as double -- deliberately NOT
    treated as safe. Stays 'breaking', matching this module's
    conservative, fail-open-to-breaking philosophy for ambiguous cases."""
    old = StructType([StructField("id", IntegerType())])
    new = StructType([StructField("id", DoubleType())])
    change_type, details = _classify(old, new)
    assert change_type == "breaking"
    assert details["retyped"] == [("id", "int", "double")]
    assert details["retyped_widened"] == []


def test_classify_additive_size_increased():
    # NEW (v10.7): a column present in both schemas whose ground-truth
    # size GREW (e.g. VARCHAR(20) -> VARCHAR(50)) is additive. Note
    # df.schema itself is identical (StringType() on both sides,
    # confirmed 2026-09-02 that Spark doesn't carry VARCHAR length) --
    # only the size_metadata dicts differ, which is the whole reason
    # this ground-truth path exists.
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    old_meta = {"test1": {"data_type": "varchar", "char_max_length": 20, "numeric_precision": None, "numeric_scale": None}}
    new_meta = {"test1": {"data_type": "varchar", "char_max_length": 50, "numeric_precision": None, "numeric_scale": None}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "additive"
    # CHANGED (v10.7.4): entries are now (name, old_display, new_display)
    # tuples carrying the actual before/after, not just the bare name.
    assert details["size_increased"] == [("test1", "varchar(20)", "varchar(50)")]
    assert details["size_decreased"] == []


def test_classify_breaking_size_decreased():
    # NEW (v10.7): a shrunk column size is breaking -- the source has
    # tightened a constraint that existing consumers may be assuming
    # the old, wider bound for.
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    old_meta = {"test1": {"data_type": "varchar", "char_max_length": 50, "numeric_precision": None, "numeric_scale": None}}
    new_meta = {"test1": {"data_type": "varchar", "char_max_length": 20, "numeric_precision": None, "numeric_scale": None}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "breaking"
    assert details["size_decreased"] == [("test1", "varchar(50)", "varchar(20)")]
    assert details["size_increased"] == []


def test_classify_size_metadata_missing_on_one_side_fails_open():
    # NEW (v10.7): if either side's size metadata is missing for a
    # column (pre-migration baseline, lookup failure, mongodb), no
    # signal is produced for that column -- fails open, doesn't block.
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    # old_column_metadata is None entirely -- e.g. a pre-v10.7 baseline row.
    change_type, details = _classify(old, new, None, None, {"test1": {"char_max_length": 50}})
    assert change_type == "unchanged"
    assert details["size_increased"] == []
    assert details["size_decreased"] == []


def test_classify_numeric_precision_decreased_is_breaking():
    # NEW (v10.7): size comparison also covers numeric_precision (e.g.
    # DECIMAL(12,2) -> DECIMAL(10,2)), not just VARCHAR length.
    old = StructType([StructField("id", IntegerType()), StructField("amount", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("amount", StringType())])
    old_meta = {"amount": {"data_type": "decimal", "char_max_length": None, "numeric_precision": 12, "numeric_scale": 2}}
    new_meta = {"amount": {"data_type": "decimal", "char_max_length": None, "numeric_precision": 10, "numeric_scale": 2}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "breaking"
    assert details["size_decreased"] == [("amount", "decimal(12,2)", "decimal(10,2)")]


def test_classify_numeric_scale_only_change_detected():
    # NEW (v10.7, fixed a same-day gap): DECIMAL(10,2) -> DECIMAL(10,4)
    # has IDENTICAL precision but a larger scale -- precision comparison
    # alone can't see this. Scale must be checked independently.
    old = StructType([StructField("id", IntegerType()), StructField("amount", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("amount", StringType())])
    old_meta = {"amount": {"data_type": "decimal", "char_max_length": None, "numeric_precision": 10, "numeric_scale": 2}}
    new_meta = {"amount": {"data_type": "decimal", "char_max_length": None, "numeric_precision": 10, "numeric_scale": 4}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "additive"
    assert details["size_increased"] == [("amount", "decimal(10,2)", "decimal(10,4)")]

    # and the shrink direction:
    old_meta2 = {"amount": {"data_type": "decimal", "char_max_length": None, "numeric_precision": 10, "numeric_scale": 4}}
    new_meta2 = {"amount": {"data_type": "decimal", "char_max_length": None, "numeric_precision": 10, "numeric_scale": 2}}
    change_type2, details2 = _classify(old, new, None, old_meta2, new_meta2)
    assert change_type2 == "breaking"
    assert details2["size_decreased"] == [("amount", "decimal(10,4)", "decimal(10,2)")]


def test_classify_varchar_max_sentinel_widening_is_additive():
    # NEW (v10.7.1, bugfix): SQL Server reports CHARACTER_MAXIMUM_LENGTH
    # = -1 for VARCHAR(MAX)/NVARCHAR(MAX) -- not a real length, a
    # sentinel for "unbounded". Before _normalize_char_length() existed,
    # a plain numeric comparison (-1 > 50 == False) would have
    # misclassified VARCHAR(50) -> VARCHAR(MAX) as a SHRINK. It must be
    # additive: nothing that fit in VARCHAR(50) can fail to fit in MAX.
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    old_meta = {"test1": {"data_type": "varchar", "char_max_length": 50, "numeric_precision": None, "numeric_scale": None}}
    new_meta = {"test1": {"data_type": "varchar", "char_max_length": -1, "numeric_precision": None, "numeric_scale": None}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "additive"
    assert details["size_increased"] == [("test1", "varchar(50)", "varchar(MAX)")]
    assert details["size_decreased"] == []


def test_classify_varchar_max_sentinel_narrowing_is_breaking():
    # NEW (v10.7.1, bugfix): the reverse direction -- VARCHAR(MAX) ->
    # VARCHAR(n) is an unambiguous shrink (an unbounded column is now
    # capped), and must classify as breaking.
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    old_meta = {"test1": {"data_type": "varchar", "char_max_length": -1, "numeric_precision": None, "numeric_scale": None}}
    new_meta = {"test1": {"data_type": "varchar", "char_max_length": 50, "numeric_precision": None, "numeric_scale": None}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "breaking"
    assert details["size_decreased"] == [("test1", "varchar(MAX)", "varchar(50)")]
    assert details["size_increased"] == []


def test_classify_varchar_max_to_max_no_signal():
    # NEW (v10.7.1, bugfix): MAX -> MAX is genuinely unchanged for this
    # column -- both sentinels normalize to the same +inf value, so no
    # false-positive drift should fire.
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    old_meta = {"test1": {"data_type": "varchar", "char_max_length": -1, "numeric_precision": None, "numeric_scale": None}}
    new_meta = {"test1": {"data_type": "varchar", "char_max_length": -1, "numeric_precision": None, "numeric_scale": None}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "unchanged"
    assert details["size_increased"] == []
    assert details["size_decreased"] == []


def test_classify_size_display_falls_back_to_other_side_data_type():
    # NEW (v10.7.6, bugfix): confirmed live 2026-09-03 -- an OLD baseline
    # recorded before v10.7.4 added "data_type" to the metadata shape has
    # no data_type key at all. Without a fallback, this produced a
    # confusing "test1 (column(50)->varchar(10))" in real Teams alerts.
    # The NEW side's data_type (freshly fetched, always present when the
    # source_type supports it) must be used as a stand-in for the OLD
    # side when the old side is missing it -- safe, since a column
    # reaching this comparison is already confirmed same-type on both
    # sides (retyped columns are excluded from `common` beforehand).
    old = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    new = StructType([StructField("id", IntegerType()), StructField("test1", StringType())])
    # old_meta deliberately has NO "data_type" key -- simulating a stale,
    # pre-v10.7.4 stored baseline.
    old_meta = {"test1": {"char_max_length": 50, "numeric_precision": None, "numeric_scale": None}}
    new_meta = {"test1": {"data_type": "varchar", "char_max_length": 10, "numeric_precision": None, "numeric_scale": None}}
    change_type, details = _classify(old, new, None, old_meta, new_meta)
    assert change_type == "breaking"
    # Both sides now show "varchar", not "column" on the old side.
    assert details["size_decreased"] == [("test1", "varchar(50)", "varchar(10)")]