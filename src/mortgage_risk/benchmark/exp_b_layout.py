"""Experiment B: folders by origination quarter versus by reporting month.

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.benchmark.exp_b_layout

Both layouts are rewritten from the same Silver rows with the same columns and
about the same number of files, so that the folder column is what differs.
The copies go to data/benchmark/ and can be deleted afterwards.
"""

import argparse
import datetime
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from mortgage_risk.benchmark.common import (
    build_benchmark_session,
    folder_mb,
    measure,
    save_result,
)

# folder column -> files per folder. 4 quarters x 18 and 18 months x 4 both
# give about 72 files, so neither layout wins only by having more files.
LAYOUTS = {"origination_vintage": 18, "reporting_month": 4}


def write_layout(silver: DataFrame, column: str, files_per_folder: int, path: Path) -> None:
    """Write one copy of the data, split into folders by the given column.

    Args:
        silver: Silver monthly rows.
        column: Folder (partition) column.
        files_per_folder: How many files each folder is split into.
        path: Output folder, replaced if it exists.
    """
    # A number from the loan id spreads rows evenly over the files of a folder.
    bucket = F.pmod(F.hash("loan_id"), F.lit(files_per_folder))
    (
        silver.repartition(200, F.col(column), bucket)
        .write.mode("overwrite")
        .partitionBy(column)
        .parquet(str(path))
    )


def aggregate(monthly: DataFrame) -> list:
    """Rows, balance and late loans per month, for whatever rows are given."""
    return (
        monthly.groupBy("reporting_month")
        .agg(
            F.count(F.lit(1)).alias("loan_months"),
            F.sum("current_actual_upb").alias("upb"),
            F.count(F.when(F.col("months_delinquent") >= 1, 1)).alias("late"),
        )
        .orderBy("reporting_month")
        .collect()
    )


def main() -> None:
    """Write both layouts, run the same queries on each and compare."""
    parser = argparse.ArgumentParser(description="Experiment B: folder layout.")
    parser.add_argument("--silver-dir", default="data/silver/monthly", type=Path)
    parser.add_argument("--work-dir", default="data/benchmark/exp_b", type=Path)
    parser.add_argument("--month", default="2026-06-01", help="month for the filter")
    parser.add_argument("--vintage", default="2025Q1", help="quarter for the filter")
    args = parser.parse_args()

    spark = build_benchmark_session()
    # Column expressions can only be built once a Spark session exists.
    month = F.lit(datetime.date.fromisoformat(args.month))
    queries = {
        "one_month": lambda df: aggregate(df.filter(F.col("reporting_month") == month)),
        "one_vintage": lambda df: aggregate(
            df.filter(F.col("origination_vintage") == args.vintage)
        ),
        "everything": aggregate,
    }
    try:
        silver = spark.read.parquet(str(args.silver_dir))
        result = {"spark_version": spark.version, "layouts": {}, "queries": {}}
        tables = {}
        for column, files_per_folder in LAYOUTS.items():
            path = args.work_dir / f"by_{column}"
            write_layout(silver, column, files_per_folder, path)
            files = list(path.rglob("*.parquet"))
            result["layouts"][column] = {"files": len(files), "size_mb": folder_mb(files)}
            tables[column] = spark.read.parquet(str(path))
            print(f"layout by {column}: {result['layouts'][column]}")

        for name, query in queries.items():
            answers = {}
            result["queries"][name] = {}
            for column, table in tables.items():
                rows, stats = measure(spark, lambda q=query, t=table: q(t))
                answers[column] = rows
                result["queries"][name][column] = stats
                print(f"{name:<12} by {column:<20} {stats}")
            if answers["origination_vintage"] != answers["reporting_month"]:
                raise RuntimeError(f"{name}: the two layouts disagree")

        # PartitionFilters in the plan shows that folders are skipped.
        print("\nPlan of one_month on the reporting_month layout:")
        tables["reporting_month"].filter(F.col("reporting_month") == month).select(
            "current_actual_upb"
        ).explain()

        print("results identical: yes")
        print("saved:", save_result("exp_b_layout", result))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()