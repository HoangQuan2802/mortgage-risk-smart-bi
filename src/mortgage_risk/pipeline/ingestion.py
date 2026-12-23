"""Read raw pipe-delimited files with Spark and check them (no output is written yet).

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.pipeline.ingestion --quarter 2025Q1

Only counts are printed, never data rows.
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mortgage_risk.pipeline.schemas import CORRUPT_COLUMN, RAW_FILE_TYPES, build_raw_schema


def build_session() -> SparkSession:
    """Create a local Spark session that uses all CPU cores.

    Returns:
        A SparkSession in local mode.
    """
    spark = (
        SparkSession.builder.master("local[*]")  # one task slot per CPU core
        .appName("bronze-ingestion")
        # In local mode the driver does all the work; the 1 GB default is small.
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw(spark: SparkSession, path: Path, columns: list[str]) -> DataFrame:
    """Describe how to read one raw file. Nothing is read until an action runs.

    Args:
        spark: Active session.
        path: Pipe-delimited text file without a header row.
        columns: Column names in file order.

    Returns:
        A DataFrame of strings, plus the corrupt-record column.
    """
    return (
        spark.read.schema(build_raw_schema(columns))
        .option("sep", "|")
        .option("header", "false")
        # The files do not use quoting, so a quote character is ordinary text.
        .option("quote", "")
        # PERMISSIVE keeps bad lines instead of dropping them or failing.
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .csv(str(path))
    )


def check_file(df: DataFrame) -> tuple[int, int]:
    """Count all rows and malformed rows in a single pass over the file.

    Args:
        df: Result of read_raw.

    Returns:
        (total_rows, corrupt_rows).
    """
    # Every column is listed in a filter-free aggregation so that Spark parses
    # whole lines. If it parsed only some columns, it could miss bad lines.
    data_columns = [c for c in df.columns if c != CORRUPT_COLUMN]
    row = df.agg(
        F.count(F.lit(1)).alias("total"),
        F.count(CORRUPT_COLUMN).alias("corrupt"),
        *[F.count(c).alias(f"n_{c}") for c in data_columns],
    ).first()
    return row["total"], row["corrupt"]


def main() -> None:
    """Read both files of one quarter and print their row counts."""
    parser = argparse.ArgumentParser(description="Check raw files of one quarter.")
    parser.add_argument("--quarter", required=True, help="for example 2025Q1")
    parser.add_argument("--raw-dir", default="data/raw/2025/txt", type=Path)
    args = parser.parse_args()

    spark = build_session()
    try:
        for file_type, columns in RAW_FILE_TYPES.items():
            path = args.raw_dir / f"{file_type}_{args.quarter}.txt"
            df = read_raw(spark, path, columns)
            total, corrupt = check_file(df)
            print(
                f"{path.name}: rows={total:,} corrupt={corrupt:,} "
                f"columns={len(columns)} partitions={df.rdd.getNumPartitions()}"
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
