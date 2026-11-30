import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    # NOTE: Delta-specific catalog/extension config is intentionally left
    # out of this local unit-test fixture -- these tests exercise pure
    # DataFrame/schema logic (dq_checks, schema_registry) that does not
    # require the Delta package to be installed in CI. Any test that
    # needs a real Delta table should configure its own SparkSession or
    # run against a Databricks cluster instead.
    session = (
        SparkSession.builder.master("local[2]")
        .appName("databricks-poc-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()
