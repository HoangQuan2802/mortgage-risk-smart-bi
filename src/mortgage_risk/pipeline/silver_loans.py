"""Build the Silver loans table: one typed, cleaned row per loan.

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.pipeline.silver_loans \
        --quarters 2025Q1 2025Q2 2025Q3 2025Q4

Silver states what the source says (types, "not available" codes as NULL).
Business labels and metrics belong to the Gold layer.

Output layout:
    data/silver/loans/origination_vintage=<quarter>/part-*.parquet

A quarter is checked completely before anything is written, so bad input never
replaces a good Silver folder. Only counts are printed, never data rows.
"""

import argparse
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from mortgage_risk.pipeline.bronze import parse_quarter
from mortgage_risk.pipeline.ingestion import build_session
from mortgage_risk.pipeline.manifest import load_manifest
from mortgage_risk.pipeline.schemas import CORRUPT_COLUMN

# column -> (Spark type, "Not Available" code from the User Guide, or None)
TYPED_COLUMNS = {
    "credit_score": ("int", "9999"),
    "original_upb": ("decimal(12,2)", None),
    "original_interest_rate": ("decimal(6,3)", None),
    "original_loan_term": ("int", None),
    "original_ltv": ("int", "999"),
    "original_cltv": ("int", "999"),
    "original_dti": ("int", "999"),
    "mortgage_insurance_pct": ("int", "999"),
    "number_of_units": ("int", "99"),
    "number_of_borrowers": ("int", "99"),
}

# Text codes that stay text: column -> "Not Available" code.
CODE_COLUMNS = {
    "loan_purpose": "9",
    "occupancy_status": "9",
    "property_type": "99",
    "channel": "9",
    "first_time_homebuyer_flag": "9",
    "property_state": None,
}

# Source months written as YYYYMM; stored as the first day of the month.
MONTH_COLUMNS = ["first_payment_date", "maturity_date"]


def without_code(name: str, code: str | None) -> Column:
    """Return the column with its "Not Available" code replaced by NULL.

    Args:
        name: Source column.
        code: Placeholder value, or None if the column has no placeholder.

    Returns:
        A string column.
    """
    if code is None:
        return F.col(name)
    return F.when(F.col(name) != code, F.col(name))


def convert(name: str) -> Column:
    """Build the cleaned, typed version of one source column.

    try_cast and try_to_timestamp return NULL instead of failing on bad text;
    count_conversion_errors then reports those cases by column name, without
    putting data values into an error message.

    Args:
        name: Column listed in TYPED_COLUMNS, CODE_COLUMNS or MONTH_COLUMNS.

    Returns:
        The converted column.
    """
    if name in MONTH_COLUMNS:
        return F.try_to_timestamp(F.col(name), F.lit("yyyyMM")).cast("date")
    if name in CODE_COLUMNS:
        return without_code(name, CODE_COLUMNS[name])
    spark_type, code = TYPED_COLUMNS[name]
    return without_code(name, code).try_cast(spark_type)


def source_value(name: str) -> Column:
    """Return the source text that is expected to convert to a value."""
    code = TYPED_COLUMNS[name][1] if name in TYPED_COLUMNS else None
    return without_code(name, code)


def count_conversion_errors(bronze: DataFrame) -> dict[str, int]:
    """Count values that were present in the source but could not be converted.

    Args:
        bronze: Bronze origination rows.

    Returns:
        {column: number of failures}, only for columns with failures.
    """
    checked = list(TYPED_COLUMNS) + MONTH_COLUMNS
    row = bronze.agg(
        *[
            F.count(F.when(source_value(c).isNotNull() & convert(c).isNull(), 1)).alias(c)
            for c in checked
        ]
    ).first()
    return {c: row[c] for c in checked if row[c] > 0}


def check_bronze(bronze: DataFrame, expected_rows: int) -> None:
    """Stop before writing if the input breaks the Silver contract.

    Args:
        bronze: Bronze origination rows of one quarter.
        expected_rows: Row count recorded in the Bronze manifest.

    Raises:
        RuntimeError: Describing the broken rule.
    """
    row = bronze.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count(CORRUPT_COLUMN).alias("corrupt"),
        F.count("loan_id").alias("with_id"),
        F.count_distinct("loan_id").alias("distinct_ids"),
    ).first()
    if row["rows"] != expected_rows:
        raise RuntimeError(f"Bronze has {row['rows']} rows, manifest says {expected_rows}")
    if row["corrupt"]:
        raise RuntimeError(f"{row['corrupt']} malformed rows in Bronze")
    if not row["rows"] == row["with_id"] == row["distinct_ids"]:
        raise RuntimeError("loan_id is missing or duplicated")
    errors = count_conversion_errors(bronze)
    if errors:
        raise RuntimeError(f"values that cannot be converted: {errors}")


def transform(bronze: DataFrame) -> DataFrame:
    """Select the serving columns and apply types.

    Args:
        bronze: Bronze origination rows.

    Returns:
        One row per loan with cleaned columns and lineage.
    """
    converted = list(TYPED_COLUMNS) + list(CODE_COLUMNS) + MONTH_COLUMNS
    return bronze.select(
        "loan_id",
        *[convert(c).alias(c) for c in converted],
        "source_file",
        "batch_id",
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
        RuntimeError: If Bronze is not complete or the contract is broken.
    """
    entry = load_manifest(args.manifest).get(f"orig/{quarter}")
    if entry is None or entry["status"] != "succeeded":
        raise RuntimeError(f"Bronze load of orig/{quarter} has not succeeded")

    partition = f"origination_vintage={quarter}"
    bronze = spark.read.parquet(str(args.bronze_dir / "orig" / partition))
    check_bronze(bronze, entry["rows"])

    output_path = args.silver_dir / "loans" / partition
    transform(bronze).write.mode("overwrite").parquet(str(output_path))

    written = spark.read.parquet(str(output_path)).count()
    if written != entry["rows"]:
        raise RuntimeError(f"Silver has {written} rows, expected {entry['rows']}")
    return written


def main() -> None:
    """Build the loans table for the requested quarters."""
    parser = argparse.ArgumentParser(description="Build Silver loans.")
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
            print(f"OK silver loans {quarter}: rows={rows:,}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()