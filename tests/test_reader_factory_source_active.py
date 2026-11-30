from unittest.mock import MagicMock

import pytest

from databricks_poc.ingestion.reader_factory import get_source_row


def _spark_returning(rows):
    spark = MagicMock()
    spark.table.return_value.filter.return_value.collect.return_value = rows
    return spark


def test_get_source_row_filters_on_is_active():
    spark = _spark_returning([MagicMock(asDict=lambda: {"source_system": "S"})])
    assert get_source_row(spark, "S") == {"source_system": "S"}
    cond = spark.table.return_value.filter.call_args[0][0]
    assert "source_system = 'S'" in cond and "is_active = true" in cond


def test_get_source_row_raises_when_inactive_or_unknown():
    with pytest.raises(ValueError, match="inactive"):
        get_source_row(_spark_returning([]), "S")
