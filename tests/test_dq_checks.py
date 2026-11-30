from databricks_poc.utils.dq_checks import run_dq_checks


def test_run_dq_checks_splits_null_merge_key(spark):
    df = spark.createDataFrame(
        [(1, "Alice"), (None, "Bob"), (3, "Carol")],
        ["CustomerID", "Name"],
    )
    clean_df, failed_df = run_dq_checks(df, merge_key="CustomerID")

    assert clean_df.count() == 2
    assert failed_df.count() == 1
    assert failed_df.collect()[0]["Name"] == "Bob"


def test_run_dq_checks_no_merge_key_passes_everything(spark):
    df = spark.createDataFrame([(1, "Alice"), (2, "Bob")], ["CustomerID", "Name"])
    clean_df, failed_df = run_dq_checks(df, merge_key=None)

    assert clean_df.count() == 2
    assert failed_df.count() == 0


def test_run_dq_checks_not_null_columns(spark):
    df = spark.createDataFrame(
        [(1, "Alice"), (2, None)],
        ["CustomerID", "Name"],
    )
    clean_df, failed_df = run_dq_checks(
        df, merge_key="CustomerID", not_null_columns=["Name"]
    )

    assert clean_df.count() == 1
    assert failed_df.count() == 1
