"""Build the Silver monthly table: one row per loan and reporting month.

Run from the project root (with the virtual environment activated), after
silver_loans:
    PYTHONPATH=src python -m mortgage_risk.pipeline.silver_monthly \
        --quarters 2025Q1 2025Q2 2025Q3 2025Q4

Adds history columns with window functions. They only look at the current and
earlier months, so no row ever uses information from its future. Business
thresholds (30+, 90+) are not applied here; they belong to the Gold layer.

Output layout:
    data/silver/monthly/origination_vintage=<quarter>/part-*.parquet

A loan belongs to exactly one origination quarter, so processing one quarter at
a time still sees the whole history of every loan.
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from mortgage_risk.pipeline.bronze import parse_quarter
from mortgage_risk.pipeline.ingestion import build_session
from mortgage_risk.pipeline.manifest import load_manifest
from mortgage_risk.pipeline.schemas import CORRUPT_COLUMN

# Documented delinquency codes: months past due, RA (REO) or XX (not available).
STATUS_PATTERN = r"^(\d{1,2}|RA|XX)$"

# column -> Spark type
TYPED_COLUMNS = {
    "current_actual_upb": "decimal(12,2)",
    "current_interest_rate": "decimal(8,3)",
    "loan_age": "int",
}


def check_bronze(bronze: DataFrame, expected_rows: int) -> None:
    """Stop before writing if the input breaks the Silver contract.

    Args:
        bronze: Bronze performance rows of one quarter.
        expected_rows: Row count recorded in the Bronze manifest.

    Raises:
        RuntimeError: Describing the broken rule.
    """
    month = F.try_to_timestamp(F.col("reporting_period"), F.lit("yyyyMM"))
    status_ok = F.coalesce(F.col("delinquency_status").rlike(STATUS_PATTERN), F.lit(False))
    failures = [
        F.count(F.when(F.col(c).isNotNull() & F.col(c).try_cast(t).isNull(), 1)).alias(c)
        for c, t in TYPED_COLUMNS.items()
    ]
    row = bronze.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count(CORRUPT_COLUMN).alias("corrupt"),
        F.count(F.when(F.col("loan_id").isNull() | month.isNull(), 1)).alias("bad_key"),
        F.count(F.when(~status_ok, 1)).alias("bad_status"),
        *failures,
    ).first()

    if row["rows"] != expected_rows:
        raise RuntimeError(f"Bronze has {row['rows']} rows, manifest says {expected_rows}")
    for name, message in [
        ("corrupt", "malformed rows"),
        ("bad_key", "rows without a valid loan_id and reporting month"),
        ("bad_status", "unknown delinquency status codes"),
    ]:
        if row[name]:
            raise RuntimeError(f"{row[name]} {message}")
    errors = {c: row[c] for c in TYPED_COLUMNS if row[c]}
    if errors:
        raise RuntimeError(f"values that cannot be converted: {errors}")

    repeated = bronze.groupBy("loan_id", "reporting_period").count()
    if repeated.filter("count > 1").limit(1).count():
        raise RuntimeError("(loan_id, reporting_period) is duplicated")


def clean(bronze: DataFrame, loans: DataFrame) -> DataFrame:
    """Type the columns and translate source codes into explicit columns.

    Args:
        bronze: Bronze performance rows.
        loans: Silver loans of the same quarter.

    Returns:
        One row per loan and month.
    """
    status = F.col("delinquency_status")
    monthly = bronze.select(
        "loan_id",
        F.try_to_timestamp(F.col("reporting_period"), F.lit("yyyyMM"))
        .cast("date")
        .alias("reporting_month"),
        *[F.col(c).try_cast(t).alias(c) for c, t in TYPED_COLUMNS.items()],
        status,
        # NULL for RA and XX: "unknown" must never look like "0 months late".
        F.when(status.rlike(r"^\d+$"), status.try_cast("int")).alias("months_delinquent"),
        (status == "XX").alias("is_unknown"),
        (status == "RA").alias("is_reo"),
        "zero_balance_code",
        F.col("zero_balance_code").isNotNull().alias("is_terminated"),
        "modification_flag",
        "source_file",
        "batch_id",
    )
    return monthly.join(
        loans.select("loan_id", "first_payment_date"), "loan_id", "left"
    ).withColumn(
        "is_before_first_payment", F.col("reporting_month") < F.col("first_payment_date")
    ).drop("first_payment_date")


def add_history(monthly: DataFrame) -> DataFrame:
    """Add columns computed from each loan's own past months.

    Args:
        monthly: Output of clean.

    Returns:
        The same rows with history columns.
    """
    # A running month number, so "two months earlier" is simple arithmetic.
    month_index = F.year("reporting_month") * 12 + F.month("reporting_month")
    by_loan = Window.partitionBy("loan_id").orderBy("month_index")
    # From the first row of the loan up to the current row.
    to_date = by_loan.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    # Calendar range: this month and the two before it, even if some are missing.
    last_3_months = by_loan.rangeBetween(-2, Window.currentRow)

    # lag() returns the previous *row*. It is the previous *month* only if the
    # month numbers differ by exactly one.
    follows_previous = F.col("month_index") - F.lag("month_index").over(by_loan) == 1

    return (
        monthly.withColumn("month_index", month_index)
        .withColumn("has_previous_month", F.coalesce(follows_previous, F.lit(False)))
        .withColumn(
            "previous_months_delinquent",
            F.when(F.col("has_previous_month"), F.lag("months_delinquent").over(by_loan)),
        )
        .withColumn("max_months_delinquent_to_date", F.max("months_delinquent").over(to_date))
        .withColumn("max_months_delinquent_3m", F.max("months_delinquent").over(last_3_months))
        # How many of the 3 months have a known status (count skips NULL).
        .withColumn("known_months_3m", F.count("months_delinquent").over(last_3_months))
        .drop("month_index")
    )


def build_quarter(spark: SparkSession, args: argparse.Namespace, quarter: str) -> int:
    """Check, transform and write one quarter.

    Args:
        spark: Active session.
        args: Command-line options.
        quarter: For example 2025Q1.

    Returns:
        Number of rows written.

    Raises:
        RuntimeError: If an input is missing or the contract is broken.
    """
    entry = load_manifest(args.manifest).get(f"perf/{quarter}")
    if entry is None or entry["status"] != "succeeded":
        raise RuntimeError(f"Bronze load of perf/{quarter} has not succeeded")

    partition = f"origination_vintage={quarter}"
    bronze = spark.read.parquet(str(args.bronze_dir / "perf" / partition))
    loans = spark.read.parquet(str(args.silver_dir / "loans" / partition))
    check_bronze(bronze, entry["rows"])

    orphans = bronze.join(loans, "loan_id", "left_anti").count()
    if orphans:
        raise RuntimeError(f"{orphans} monthly rows have no loan in Silver")

    output_path = args.silver_dir / "monthly" / partition
    add_history(clean(bronze, loans)).write.mode("overwrite").parquet(str(output_path))

    written = spark.read.parquet(str(output_path)).count()
    if written != entry["rows"]:
        raise RuntimeError(f"Silver has {written} rows, expected {entry['rows']}")
    return written


def main() -> None:
    """Build the monthly table for the requested quarters."""
    parser = argparse.ArgumentParser(description="Build Silver monthly.")
    parser.add_argument("--quarters", required=True, nargs="+", type=parse_quarter)
    parser.add_argument("--bronze-dir", default="data/bronze", type=Path)
    parser.add_argument("--silver-dir", default="data/silver", type=Path)
    parser.add_argument(
        "--manifest", default="artifacts/manifests/bronze.json", type=Path
    )
    args = parser.parse_args()

    spark = build_session()
    try:
        for quarter in args.quarters:
            rows = build_quarter(spark, args, quarter)
            print(f"OK silver monthly {quarter}: rows={rows:,}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()