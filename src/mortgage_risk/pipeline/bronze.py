"""Write raw files to the Bronze layer as Parquet and reconcile row counts.

Run from the project root (with the virtual environment activated):
    PYTHONPATH=src python -m mortgage_risk.pipeline.bronze \
        --batch-id batch1 --quarters 2025Q1 2025Q2

Output layout (one folder per file type and origination quarter):
    data/bronze/<orig|perf>/origination_vintage=<quarter>/part-*.parquet

Every load is recorded in a manifest. A quarter whose source file has not
changed since its last successful load is skipped (use --force to reload it).
A reload replaces only that quarter's folder, so it never duplicates rows and
never touches other quarters. If a load fails halfway, that folder may be
incomplete; the manifest marks it "failed" and the next run loads it again.
"""

import argparse
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from mortgage_risk.pipeline.ingestion import build_session, read_raw
from mortgage_risk.pipeline.manifest import (
    file_sha256,
    is_up_to_date,
    load_manifest,
    save_manifest,
    utc_now,
)
from mortgage_risk.pipeline.schemas import CORRUPT_COLUMN, RAW_FILE_TYPES

SOURCE_RELEASE = "historical_data_2025"
QUARTER_PATTERN = re.compile(r"\d{4}Q[1-4]")


def parse_quarter(value: str) -> str:
    """Accept only values such as 2025Q1.

    The quarter becomes part of a folder that is overwritten, so an empty or
    mistyped value must never reach the writer.

    Args:
        value: Text typed on the command line.

    Returns:
        The same text if it is a valid quarter.
    """
    if not QUARTER_PATTERN.fullmatch(value):
        raise argparse.ArgumentTypeError(f"invalid quarter: {value!r}")
    return value


def write_bronze(
    spark: SparkSession,
    raw_path: Path,
    columns: list[str],
    output_path: Path,
    batch_id: str,
) -> tuple[int, int]:
    """Convert one raw text file to Parquet and verify that no row was lost.

    Args:
        spark: Active session.
        raw_path: Source text file.
        columns: Column names in file order.
        output_path: Folder of this file type and quarter. It is replaced.
        batch_id: Label of the load, stored with every row.

    Returns:
        (rows_written, corrupt_rows).

    Raises:
        RuntimeError: If the Parquet row count differs from the source line count.
    """
    df = (
        read_raw(spark, raw_path, columns)
        # Lineage columns: where each row came from and when it was loaded.
        .withColumn("source_file", F.lit(raw_path.name))
        .withColumn("source_release", F.lit(SOURCE_RELEASE))
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("ingested_at", F.current_timestamp())
    )
    df.write.mode("overwrite").parquet(str(output_path))

    # Count the source as plain lines, independently of the CSV parser, and the
    # output from what is really on disk.
    source_rows = spark.read.text(str(raw_path)).count()
    written = spark.read.parquet(str(output_path))
    totals = written.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count(CORRUPT_COLUMN).alias("corrupt"),
    ).first()

    if totals["rows"] != source_rows:
        raise RuntimeError(
            f"{raw_path.name}: source has {source_rows:,} lines "
            f"but Bronze has {totals['rows']:,} rows"
        )
    return totals["rows"], totals["corrupt"]


def load_one(
    spark: SparkSession,
    args: argparse.Namespace,
    file_type: str,
    quarter: str,
) -> None:
    """Load one file unless it is already loaded, and record the outcome.

    Args:
        spark: Active session.
        args: Command-line options.
        file_type: "orig" or "perf".
        quarter: For example 2025Q1.
    """
    raw_path = args.raw_dir / f"{file_type}_{quarter}.txt"
    # "name=value" folders let Spark and DuckDB read the quarter back as a
    # column and skip folders that a query does not need.
    output_path = args.bronze_dir / file_type / f"origination_vintage={quarter}"
    key = f"{file_type}/{quarter}"

    manifest = load_manifest(args.manifest)
    checksum = file_sha256(raw_path)
    if not args.force and is_up_to_date(manifest.get(key), checksum, output_path):
        print(f"SKIP {file_type} {quarter}: source unchanged, already loaded")
        return

    entry = {
        "status": "running",
        "batch_id": args.batch_id,
        "source_file": raw_path.name,
        "source_sha256": checksum,
        "output_path": str(output_path),
        "started_at": utc_now(),
    }
    manifest[key] = entry
    # Saved before writing: a crash leaves "running", which is never trusted.
    save_manifest(args.manifest, manifest)

    try:
        rows, corrupt = write_bronze(
            spark, raw_path, RAW_FILE_TYPES[file_type], output_path, args.batch_id
        )
    except Exception as error:
        # Only the error type: Spark messages can quote rows of licensed data.
        entry.update(status="failed", error=type(error).__name__, finished_at=utc_now())
        save_manifest(args.manifest, manifest)
        raise

    entry.update(
        status="succeeded", rows=rows, corrupt_rows=corrupt, finished_at=utc_now()
    )
    save_manifest(args.manifest, manifest)
    print(f"OK {file_type} {quarter}: rows={rows:,} corrupt={corrupt:,}")


def main() -> None:
    """Load the origination and performance files of the requested quarters."""
    parser = argparse.ArgumentParser(description="Load raw files into Bronze.")
    parser.add_argument("--quarters", required=True, nargs="+", type=parse_quarter)
    parser.add_argument("--batch-id", required=True, help="for example batch1")
    parser.add_argument("--raw-dir", default="data/raw/2025/txt", type=Path)
    parser.add_argument("--bronze-dir", default="data/bronze", type=Path)
    parser.add_argument(
        "--manifest", default="artifacts/manifests/bronze.json", type=Path
    )
    parser.add_argument("--force", action="store_true", help="reload even if unchanged")
    args = parser.parse_args()

    spark = build_session()
    try:
        for quarter in args.quarters:
            for file_type in RAW_FILE_TYPES:
                load_one(spark, args, file_type, quarter)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()