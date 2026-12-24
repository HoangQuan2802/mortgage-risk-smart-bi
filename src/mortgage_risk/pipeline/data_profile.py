"""Profile the Bronze layer to decide the Silver cleaning rules.

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.pipeline.data_profile

Only aggregates are printed (counts, code values, ranges). Loan identifiers and
data rows are never shown, so the output can be shared safely.
"""

import argparse
import operator
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from mortgage_risk.pipeline.ingestion import build_session

# Low-cardinality code columns whose values need a documented meaning.
ORIGINATION_CODES = ["loan_purpose", "occupancy_status", "channel"]
PERFORMANCE_CODES = ["delinquency_status", "zero_balance_code", "modification_flag"]

# Numeric columns that are still text in Bronze.
ORIGINATION_NUMBERS = [
    "credit_score",
    "original_dti",
    "original_ltv",
    "original_upb",
    "original_interest_rate",
]


def check_keys(df: DataFrame, keys: list[str], name: str) -> None:
    """Report whether the expected natural key is complete and unique.

    Args:
        df: Table to check.
        keys: Columns that should identify exactly one row.
        name: Label used in the output.
    """
    # One row per key with the number of times it appears (needs a shuffle).
    per_key = df.groupBy(*keys).count()
    # A key with any empty part cannot identify a row.
    has_null = reduce(operator.or_, [F.col(k).isNull() for k in keys])
    result = per_key.agg(
        F.sum("count").alias("rows"),
        F.count(F.lit(1)).alias("distinct_keys"),
        F.sum(F.when(F.col("count") > 1, 1).otherwise(0)).alias("duplicated_keys"),
        F.sum(F.when(has_null, F.col("count")).otherwise(0)).alias("rows_null_key"),
    ).first()
    print(f"\n[{name}] key={keys}")
    print(
        f"  rows={result['rows']:,} distinct_keys={result['distinct_keys']:,} "
        f"duplicated_keys={result['duplicated_keys']:,} "
        f"rows_with_null_key={result['rows_null_key']:,}"
    )


def check_relationship(orig: DataFrame, perf: DataFrame) -> None:
    """Count loans that exist on one side of the join only.

    Args:
        orig: Origination rows.
        perf: Monthly performance rows.
    """
    orig_ids = orig.select("loan_id").distinct()
    perf_ids = perf.select("loan_id").distinct()
    # left_anti keeps the rows of the left side that have no match on the right.
    orphans = perf_ids.join(orig_ids, "loan_id", "left_anti").count()
    silent = orig_ids.join(perf_ids, "loan_id", "left_anti").count()
    print("\n[relationship]")
    print(f"  loans in performance without origination: {orphans:,}")
    print(f"  loans in origination without performance: {silent:,}")


def check_vintage(orig: DataFrame) -> None:
    """Check that the quarter inside the loan id matches the folder quarter.

    A loan id looks like PYYQnXXXXXXX: product letter, year, quarter, sequence.
    """
    # substring is 1-based: characters 2-5 of the id are "YYQn".
    mismatches = orig.filter(
        F.substring("loan_id", 2, 4) != F.substring("origination_vintage", 3, 4)
    ).count()
    print(f"\n[vintage] loan id quarter differs from folder quarter: {mismatches:,}")


def check_periods(perf: DataFrame) -> None:
    """Report the reporting month range and values that are not YYYYMM."""
    is_month = F.col("reporting_period").rlike(r"^\d{4}(0[1-9]|1[0-2])$")
    result = perf.agg(
        F.min(F.when(is_month, F.col("reporting_period"))).alias("first"),
        F.max(F.when(is_month, F.col("reporting_period"))).alias("last"),
        F.sum(F.when(is_month, 0).otherwise(1)).alias("invalid"),
    ).first()
    print(
        f"\n[reporting_period] first={result['first']} last={result['last']} "
        f"invalid_or_empty={result['invalid']:,}"
    )


def check_codes(df: DataFrame, columns: list[str]) -> None:
    """Print how often each value of a code column occurs.

    Args:
        df: Table to check.
        columns: Low-cardinality columns.
    """
    for column in columns:
        print(f"\n[codes] {column}")
        # Code columns have few values, so bringing the counts back is safe.
        for row in df.groupBy(column).count().orderBy(F.desc("count")).limit(30).collect():
            print(f"  {str(row[column]):<8} {row['count']:>12,}")


def check_numbers(df: DataFrame, columns: list[str]) -> None:
    """Report empty values, "all nines" placeholders and the remaining range.

    Args:
        df: Table to check.
        columns: Numeric columns stored as text.
    """
    print("\n[numbers] column: empty | all_nines (values) | not_numeric | min..max")
    for column in columns:
        text = F.col(column)
        # Placeholders such as 999 or 9999 usually mean "not available".
        nines = text.rlike(r"^9{3,}$")
        number = text.cast("double")
        usable = F.when(~nines, number)
        result = df.agg(
            F.sum(F.when(text.isNull(), 1).otherwise(0)).alias("empty"),
            F.sum(F.when(nines, 1).otherwise(0)).alias("nines"),
            F.collect_set(F.when(nines, text)).alias("nine_values"),
            F.sum(F.when(text.isNotNull() & number.isNull(), 1).otherwise(0)).alias("bad"),
            F.min(usable).alias("low"),
            F.max(usable).alias("high"),
        ).first()
        print(
            f"  {column}: {result['empty']:,} | {result['nines']:,} "
            f"{result['nine_values']} | {result['bad']:,} | "
            f"{result['low']}..{result['high']}"
        )


def main() -> None:
    """Run all checks on the Bronze tables."""
    parser = argparse.ArgumentParser(description="Profile the Bronze layer.")
    parser.add_argument("--bronze-dir", default="data/bronze", type=Path)
    args = parser.parse_args()

    spark = build_session()
    try:
        orig = spark.read.parquet(str(args.bronze_dir / "orig"))
        perf = spark.read.parquet(str(args.bronze_dir / "perf"))

        check_keys(orig, ["loan_id"], "origination")
        check_keys(perf, ["loan_id", "reporting_period"], "performance")
        check_relationship(orig, perf)
        check_vintage(orig)
        check_periods(perf)
        check_codes(perf, PERFORMANCE_CODES)
        check_codes(orig, ORIGINATION_CODES)
        check_numbers(orig, ORIGINATION_NUMBERS)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()