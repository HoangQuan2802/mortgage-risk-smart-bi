"""Shared measuring code for the experiments.

Time is measured with a wall clock around the action. Bytes read come from the
Spark UI's REST API, so they are what Spark itself reports.
"""

import json
import statistics
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path
from urllib.parse import urlparse

from pyspark.sql import SparkSession


def stage_metrics(spark: SparkSession) -> dict[int, dict]:
    """Return Spark's metrics for every stage run so far, keyed by stage id."""
    port = urlparse(spark.sparkContext.uiWebUrl).port
    url = (
        f"http://localhost:{port}/api/v1/applications/"
        f"{spark.sparkContext.applicationId}/stages"
    )
    with urllib.request.urlopen(url) as response:
        return {stage["stageId"]: stage for stage in json.load(response)}


def measure(
    spark: SparkSession, action: Callable[[], list], repeats: int = 3
) -> tuple[list, dict]:
    """Run an action several times and summarise time and I/O.

    One extra warm-up run is made first and thrown away, so that JVM start-up
    costs do not count against whichever variant happens to run first.

    Args:
        spark: Active session.
        action: Function that triggers one Spark action and returns its rows.
        repeats: Number of measured runs.

    Returns:
        (rows of the last run, {median_seconds, all_seconds, input_mb, shuffle_mb}).
        The megabytes are those of one run.
    """
    action()
    seconds, rows = [], []
    for _ in range(repeats):
        before = set(stage_metrics(spark))
        start = time.perf_counter()
        rows = action()
        seconds.append(time.perf_counter() - start)
    # The metrics are published asynchronously; give the last stage a moment.
    time.sleep(1)
    new = [stage for key, stage in stage_metrics(spark).items() if key not in before]
    return rows, {
        "median_seconds": round(statistics.median(seconds), 2),
        "all_seconds": [round(value, 2) for value in seconds],
        "input_mb": round(sum(s["inputBytes"] for s in new) / 1024**2, 2),
        "shuffle_mb": round(sum(s["shuffleWriteBytes"] for s in new) / 1024**2, 2),
    }


def folder_mb(paths: list[Path]) -> float:
    """Return the total size on disk of the given files, in MiB."""
    return round(sum(path.stat().st_size for path in paths) / 1024**2, 1)


def save_result(name: str, result: dict) -> Path:
    """Store a result as JSON under artifacts/benchmarks (ignored by Git).

    Args:
        name: Experiment name, used as the file name.
        result: Measurements and settings.

    Returns:
        The path written.
    """
    path = Path("artifacts/benchmarks") / f"{name}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    return path


def build_benchmark_session() -> SparkSession:
    """Create the Spark session used by all experiments.

    Vectored reads of Parquet are switched off because with them Spark's
    "input bytes" metric misses most of what is read from Parquet files. In our
    check, query results and run times stayed the same; only the metric changed.

    Returns:
        A local SparkSession with the same resources as the pipeline.
    """
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("benchmark")
        .config("spark.driver.memory", "4g")
        .config("spark.hadoop.parquet.hadoop.vectored.io.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark