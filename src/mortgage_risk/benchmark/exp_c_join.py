"""Experiment C: join strategy and number of shuffle partitions.

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.benchmark.exp_c_join

Part 1 joins monthly rows to their loan's state in three ways. Part 2 groups by
loan with different numbers of shuffle partitions. Adaptive Query Execution
(AQE) is switched off except where stated, so that Spark does not change the
plan that is being measured.
"""

import argparse
import contextlib
import io
import re
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mortgage_risk.benchmark.common import build_benchmark_session, measure, save_result


def set_options(spark: SparkSession, aqe: bool, broadcast_mb: int, partitions: int) -> None:
    """Set the three settings that the variants differ in.

    Args:
        spark: Active session.
        aqe: Whether Spark may re-optimise the plan while running.
        broadcast_mb: Largest table Spark may broadcast by itself; -1 disables.
        partitions: Number of partitions after a shuffle.
    """
    threshold = -1 if broadcast_mb < 0 else broadcast_mb * 1024**2
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", threshold)
    spark.conf.set("spark.sql.shuffle.partitions", partitions)


def join_operators(df: DataFrame) -> list[str]:
    """Return the join operators named in the physical plan.

    With AQE on, this is the plan Spark intends before running.
    """
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain()
    return sorted(set(re.findall(r"\b\w*(?:Join)\b", buffer.getvalue())))


def by_state(monthly: DataFrame, loans: DataFrame) -> DataFrame:
    """Loan-months and late loan-months per state."""
    return (
        monthly.join(loans, "loan_id")
        .groupBy("property_state")
        .agg(
            F.count(F.lit(1)).alias("loan_months"),
            F.count(F.when(F.col("months_delinquent") >= 1, 1)).alias("late"),
        )
        .orderBy("property_state")
    )


def worst_status(monthly: DataFrame) -> DataFrame:
    """Group by loan (about a million groups), then count loans by worst status."""
    return (
        monthly.groupBy("loan_id")
        .agg(F.max("months_delinquent").alias("worst"))
        .groupBy("worst")
        .count()
        .orderBy("worst")
    )


def main() -> None:
    """Run both parts, check that variants agree and save the measurements."""
    parser = argparse.ArgumentParser(description="Experiment C: joins and shuffles.")
    parser.add_argument("--silver-dir", default="data/silver", type=Path)
    args = parser.parse_args()

    spark = build_benchmark_session()
    try:
        monthly = spark.read.parquet(str(args.silver_dir / "monthly")).select(
            "loan_id", "months_delinquent"
        )
        loans = spark.read.parquet(str(args.silver_dir / "loans")).select(
            "loan_id", "property_state"
        )
        result = {"spark_version": spark.version, "join": {}, "partitions": {}}

        print("Part 1: join strategy (200 shuffle partitions)")
        # name -> (AQE, automatic broadcast limit in MiB, loans table to join)
        variants = {
            "sort_merge": (False, -1, loans),
            "broadcast": (False, -1, F.broadcast(loans)),
            "spark_default": (True, 10, loans),
        }
        answers = []
        for name, (aqe, limit, right) in variants.items():
            set_options(spark, aqe, limit, 200)
            operators = join_operators(by_state(monthly, right))
            rows, stats = measure(spark, lambda t=right: by_state(monthly, t).collect())
            answers.append(rows)
            result["join"][name] = {**stats, "planned_join": operators}
            print(f"  {name:<14} {operators} {stats}")
        if any(rows != answers[0] for rows in answers):
            raise RuntimeError("join variants disagree")

        print("Part 2: shuffle partitions (AQE off, then AQE on)")
        answers = []
        for name, aqe, partitions in [
            ("8", False, 8),
            ("200", False, 200),
            ("2000", False, 2000),
            ("aqe_from_200", True, 200),
        ]:
            set_options(spark, aqe, 10, partitions)
            rows, stats = measure(spark, lambda: worst_status(monthly).collect())
            answers.append(rows)
            result["partitions"][name] = stats
            print(f"  {name:<14} {stats}")
        if any(rows != answers[0] for rows in answers):
            raise RuntimeError("partition variants disagree")

        print("results identical: yes")
        print("saved:", save_result("exp_c_join", result))
        print("Spark UI: http://localhost:4040")
        # The UI disappears when the session stops.
        if sys.stdin.isatty():
            input("Open the UI, then press Enter to stop Spark...")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()