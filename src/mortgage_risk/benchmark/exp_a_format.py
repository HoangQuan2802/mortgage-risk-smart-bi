"""Experiment A: the same queries on raw pipe text and on Bronze Parquet.

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.benchmark.exp_a_format

Both inputs hold the same performance rows with every column as a string, so
both queries do the same casting. Only the file format differs.
"""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from mortgage_risk.benchmark.common import (
    build_benchmark_session,
    folder_mb,
    measure,
    save_result,
)
from mortgage_risk.pipeline.ingestion import read_raw
from mortgage_risk.pipeline.schemas import PERFORMANCE_COLUMNS


def all_months(perf: DataFrame) -> list:
    """Query 1: rows and balance per reporting month (reads every row)."""
    return (
        perf.groupBy("reporting_period")
        .agg(
            F.count(F.lit(1)).alias("loan_months"),
            F.sum(F.col("current_actual_upb").cast("decimal(18,2)")).alias("upb"),
        )
        .orderBy("reporting_period")
        .collect()
    )


def one_month(perf: DataFrame) -> list:
    """Query 2: the same aggregation for one month (a selective filter)."""
    return all_months(perf.filter(F.col("reporting_period") == "202606"))


def main() -> None:
    """Run both queries on both formats and compare results, time and bytes."""
    parser = argparse.ArgumentParser(description="Experiment A: text vs Parquet.")
    parser.add_argument("--raw-dir", default="data/raw/2025/txt", type=Path)
    parser.add_argument("--bronze-dir", default="data/bronze", type=Path)
    args = parser.parse_args()

    text_files = sorted(args.raw_dir.glob("perf_*.txt"))
    parquet_dir = args.bronze_dir / "perf"

    spark = build_benchmark_session()
    try:
        inputs = {
            # read_raw takes one path; union the quarters into one DataFrame.
            "text": read_raw(spark, text_files[0], PERFORMANCE_COLUMNS),
            "parquet": spark.read.parquet(str(parquet_dir)),
        }
        for path in text_files[1:]:
            inputs["text"] = inputs["text"].union(read_raw(spark, path, PERFORMANCE_COLUMNS))

        result = {
            "spark_version": spark.version,
            "cores": spark.sparkContext.defaultParallelism,
            "size_on_disk_mb": {
                "text": folder_mb(text_files),
                "parquet": folder_mb(list(parquet_dir.rglob("*.parquet"))),
            },
            "queries": {},
        }
        for query in (all_months, one_month):
            answers = {}
            result["queries"][query.__name__] = {}
            for name, df in inputs.items():
                rows, stats = measure(spark, lambda q=query, d=df: q(d))
                answers[name] = rows
                result["queries"][query.__name__][name] = stats
                print(f"{query.__name__:<11} {name:<8} {stats}")
            # A faster answer only counts if it is the same answer.
            if answers["text"] != answers["parquet"]:
                raise RuntimeError(f"{query.__name__}: the two formats disagree")

        print("size on disk (MiB):", result["size_on_disk_mb"])
        print("results identical: yes")
        print("saved:", save_result("exp_a_format", result))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()