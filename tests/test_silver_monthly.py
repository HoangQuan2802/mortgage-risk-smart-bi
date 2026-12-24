"""Tests for the Silver monthly logic, on a tiny synthetic loan history.

A wrong window would not raise an error; it would silently produce wrong
delinquency numbers. These tests pin the expected values by hand.

Run from the project root:
    python -m pytest
"""

import os
import sys
from datetime import date

import pytest
from pyspark.sql import DataFrame, SparkSession

from mortgage_risk.pipeline.schemas import CORRUPT_COLUMN
from mortgage_risk.pipeline.silver_monthly import add_history, check_bronze, clean

BRONZE_SCHEMA = (
    "loan_id string, reporting_period string, current_actual_upb string, "
    "current_interest_rate string, loan_age string, delinquency_status string, "
    "zero_balance_code string, modification_flag string, source_file string, "
    f"batch_id string, {CORRUPT_COLUMN} string"
)


@pytest.fixture(scope="module")
def spark():
    """One small local Spark session shared by the tests in this file."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield session
    session.stop()


def bronze_rows(spark: SparkSession, rows: list[tuple[str, str, str]]) -> DataFrame:
    """Build Bronze-like rows from (loan_id, YYYYMM, status) tuples."""
    full = [
        (loan, month, "1000", "6.0", "1", status, None, None, "f", "b", None)
        for loan, month, status in rows
    ]
    return spark.createDataFrame(full, BRONZE_SCHEMA)


@pytest.fixture(scope="module")
def history(spark):
    """Silver result for loan A (May is missing) and loan B (one month)."""
    bronze = bronze_rows(
        spark,
        [
            # Deliberately out of order: the window must sort by month itself.
            ("A", "202507", "RA"),
            ("A", "202501", "XX"),
            ("A", "202503", "01"),
            ("A", "202502", "00"),
            ("A", "202506", "00"),
            ("A", "202504", "02"),
            ("B", "202502", "00"),
        ],
    )
    loans = spark.createDataFrame(
        [("A", date(2025, 2, 1)), ("B", date(2025, 2, 1))],
        "loan_id string, first_payment_date date",
    )
    rows = add_history(clean(bronze, loans)).collect()
    return {(r["loan_id"], r["reporting_month"].month): r for r in rows}


def test_unknown_and_reo_are_not_zero_months_late(history):
    assert history["A", 1]["months_delinquent"] is None
    assert history["A", 1]["is_unknown"] and history["A", 1]["is_before_first_payment"]
    assert history["A", 7]["months_delinquent"] is None
    assert history["A", 7]["is_reo"]


def test_missing_month_is_not_treated_as_consecutive(history):
    assert history["A", 4]["previous_months_delinquent"] == 1
    assert history["A", 6]["has_previous_month"] is False
    assert history["A", 6]["previous_months_delinquent"] is None


def test_windows_use_only_the_past_and_the_calendar(history):
    # No leakage: March does not know about April's two months late.
    assert history["A", 3]["max_months_delinquent_to_date"] == 1
    assert history["A", 6]["max_months_delinquent_to_date"] == 2
    # June looks at April to June; May is missing, so only two months are known.
    assert history["A", 6]["max_months_delinquent_3m"] == 2
    assert history["A", 6]["known_months_3m"] == 2


def test_loans_do_not_share_history(history):
    assert history["B", 2]["max_months_delinquent_to_date"] == 0
    assert history["B", 2]["has_previous_month"] is False


@pytest.mark.parametrize(
    "rows, message",
    [
        ([("A", "202502", "00"), ("A", "202502", "01")], "duplicated"),
        ([("A", "202502", "??")], "unknown delinquency status"),
    ],
)
def test_bad_input_is_rejected(spark, rows, message):
    with pytest.raises(RuntimeError, match=message):
        check_bronze(bronze_rows(spark, rows), expected_rows=len(rows))