import json
from unittest.mock import MagicMock

import pytest

from databricks_poc.utils.row_filters import get_row_filter, as_mongo_filter_dict


def _r(filter_type, expr=None, column=None, lo=None, hi=None):
    return {"filter_type": filter_type, "filter_expr": expr,
            "column_name": column, "min_value": lo, "max_value": hi}


def _spark_with(*rows):
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = list(rows)
    return fake_spark


def test_get_row_filter_returns_none_when_control_table_missing():
    # Same convention as test_check_constraints.py: a MagicMock spark
    # with tableExists() -> False, since a real local SparkSession
    # can't resolve a 3-level datawarehouse_poc.control namespace outside
    # Unity Catalog. Fail-open, same as
    # check_constraints._load_active_constraints(): a table with
    # nothing registered must ingest exactly as it did before this
    # feature existed.
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = False

    result = get_row_filter(fake_spark, "AdventureWorksLT", "SalesLT.SomeLogTable")
    assert result is None


def test_get_row_filter_queries_ingestion_rules_with_row_scope():
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = []

    get_row_filter(fake_spark, "AdventureWorksLT", "SalesLT.SomeLogTable")

    fake_spark.catalog.tableExists.assert_called_once_with("datawarehouse_poc.control.ingestion_rules")
    issued_sql = fake_spark.sql.call_args[0][0]
    assert "datawarehouse_poc.control.ingestion_rules" in issued_sql
    assert "rule_type AS filter_type" in issued_sql
    assert "rule_value AS filter_expr" in issued_sql
    assert "rule_scope = 'ROW'" in issued_sql
    assert "is_active = true" in issued_sql


def test_get_row_filter_returns_none_when_no_active_row():
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = []

    result = get_row_filter(fake_spark, "AdventureWorksLT", "SalesLT.SomeLogTable")
    assert result is None


def test_get_row_filter_returns_registered_sql_filter():
    fake_row = _r("SQL", "log_status = 'FAILED'")
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = [fake_row]

    result = get_row_filter(fake_spark, "AdventureWorksLT", "SalesLT.SomeLogTable")
    assert result == {"filter_type": "SQL", "filter_expr": "log_status = 'FAILED'"}


def test_get_row_filter_rejects_unknown_filter_type():
    fake_row = _r("XML", "<bad/>")
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = [fake_row]

    with pytest.raises(ValueError):
        get_row_filter(fake_spark, "AdventureWorksLT", "SalesLT.SomeLogTable")


def test_get_row_filter_rejects_malformed_mongo_json():
    fake_row = _r("MONGO_JSON", "{not valid json")
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    fake_spark.sql.return_value.collect.return_value = [fake_row]

    with pytest.raises(ValueError):
        get_row_filter(fake_spark, "Sample_Retail_Ops", "pos_transactions")


def test_as_mongo_filter_dict_parses_json():
    row_filter = {"filter_type": "MONGO_JSON", "filter_expr": '{"log.status": "FAILED"}'}
    assert as_mongo_filter_dict(row_filter) == {"log.status": "FAILED"}


def test_as_mongo_filter_dict_rejects_sql_filter_type():
    row_filter = {"filter_type": "SQL", "filter_expr": "log_status = 'FAILED'"}
    with pytest.raises(ValueError):
        as_mongo_filter_dict(row_filter)


# ---- v10.12: multiple + structured rules -------------------------------

def test_multiple_structured_rules_are_anded_for_sql():
    spark = _spark_with(
        _r("EQ", "male", column="gender"),
        _r("BETWEEN", column="age", lo=15.0, hi=40.0),
    )
    result = get_row_filter(spark, "Src", "dbo.Customer", "azuresql")
    assert result == {
        "filter_type": "SQL",
        "filter_expr": "(gender = 'male') AND (age BETWEEN 15 AND 40)",
    }


def test_in_rule_and_quote_escaping():
    spark = _spark_with(_r("IN", "o'brien, x", column="name"))
    result = get_row_filter(spark, "Src", "dbo.T", "postgresql")
    assert result["filter_expr"] == "name IN ('o''brien', 'x')"


def test_between_with_string_bounds():
    spark = _spark_with(_r("BETWEEN", "2026-01-01,2026-06-30", column="order_date"))
    result = get_row_filter(spark, "Src", "dbo.T", "mysql")
    assert result["filter_expr"] == "order_date BETWEEN '2026-01-01' AND '2026-06-30'"


def test_structured_rules_render_as_mongo_and():
    spark = _spark_with(
        _r("EQ", "male", column="gender"),
        _r("BETWEEN", column="age", lo=15.0, hi=40.0),
    )
    result = get_row_filter(spark, "Src", "customers", "mongodb")
    assert result["filter_type"] == "MONGO_JSON"
    assert json.loads(result["filter_expr"]) == {
        "$and": [{"gender": "male"}, {"age": {"$gte": 15, "$lte": 40}}]
    }


def test_free_sql_and_structured_can_mix():
    spark = _spark_with(_r("SQL", "a = 1 OR a = 2"), _r("EQ", "x", column="b"))
    result = get_row_filter(spark, "Src", "dbo.T", "azuresql")
    assert result["filter_expr"] == "(a = 1 OR a = 2) AND (b = 'x')"


def test_invalid_column_name_rejected():
    spark = _spark_with(_r("EQ", "x", column="a; DROP TABLE t"))
    with pytest.raises(ValueError):
        get_row_filter(spark, "Src", "dbo.T", "azuresql")


def test_sql_rule_rejected_on_mongodb_and_mongo_rule_on_sql():
    with pytest.raises(ValueError):
        get_row_filter(_spark_with(_r("SQL", "a = 1")), "S", "t", "mongodb")
    with pytest.raises(ValueError):
        get_row_filter(_spark_with(_r("MONGO_JSON", "{}")), "S", "t", "azuresql")


def test_structured_rule_without_source_type_rejected():
    with pytest.raises(ValueError):
        get_row_filter(_spark_with(_r("EQ", "x", column="a")), "S", "t")


def test_between_missing_bounds_rejected():
    with pytest.raises(ValueError):
        get_row_filter(_spark_with(_r("BETWEEN", column="age")), "S", "t", "azuresql")
