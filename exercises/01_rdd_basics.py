"""Spark fundamentals: RDD transformations, lazy evaluation and lineage.

Uses a tiny synthetic data set (no real loan data) to answer one question:
"How many delinquent loan-months does each state have?"

The same question is solved twice, with the low-level RDD API and with the
DataFrame API, so the two can be compared.

Run from the project root (with the virtual environment activated):
    python exercises/01_rdd_basics.py
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# One line per loan: loan_id|state|delinquency status for months 1..4
# (0 = current, 1 = 30 days past due, 2 = 60 days, 3 = 90 days).
SYNTHETIC_LOANS = [
    "L001|CA|0,0,1,2",
    "L002|CA|0,0,0,0",
    "L003|TX|1,2,3,3",
    "L004|TX|0,1,0,0",
    "L005|NY|0,0,0,1",
    "L006|NY|0,0,0,0",
]


def build_session() -> SparkSession:
    """Create a local Spark session that uses four CPU cores.

    Returns:
        A SparkSession running in local mode (driver and executor share one JVM).
    """
    # Python workers must use the same interpreter as this script. Without this,
    # Spark may start the system Python and fail with a version mismatch.
    os.environ["PYSPARK_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder.master("local[4]")  # 4 tasks can run in parallel
        .appName("rdd-basics")
        .config("spark.sql.shuffle.partitions", "4")  # default 200 is too many here
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_loan(line: str) -> list[tuple[str, str, int, int]]:
    """Turn one loan line into one record per month.

    Args:
        line: Text in the form "loan_id|state|s1,s2,s3,s4".

    Returns:
        A list of (loan_id, state, month_number, delinquency_status) tuples.
    """
    loan_id, state, statuses = line.split("|")
    return [
        (loan_id, state, month, int(status))
        for month, status in enumerate(statuses.split(","), start=1)
    ]


def run_rdd_version(spark: SparkSession) -> None:
    """Count delinquent loan-months per state with RDD operations."""
    sc = spark.sparkContext

    # An RDD is a collection split into partitions that are processed in parallel.
    lines = sc.parallelize(SYNTHETIC_LOANS, numSlices=3)
    print("Number of partitions:", lines.getNumPartitions())
    # glom() groups the elements of each partition so we can see the split.
    print("Lines per partition:", [len(part) for part in lines.glom().collect()])

    # Transformations are lazy: the next four lines only describe the work.
    loan_months = lines.flatMap(parse_loan)  # 1 line -> many records
    delinquent = loan_months.filter(lambda rec: rec[3] >= 1)  # keep 30+ days
    pairs = delinquent.map(lambda rec: (rec[1], 1))  # (state, 1)
    counts = pairs.reduceByKey(lambda a, b: a + b)  # needs a shuffle

    # Lineage: the chain of steps Spark can replay to rebuild a lost partition.
    print("\n--- RDD lineage ---")
    print(counts.toDebugString().decode())

    # collect() is an action: only now does Spark run a job. Safe here because
    # the result has one row per state.
    print("\nRDD result:", sorted(counts.collect()))


def run_dataframe_version(spark: SparkSession) -> None:
    """Answer the same question with the DataFrame API and show the plan."""
    loan_months = spark.createDataFrame(
        spark.sparkContext.parallelize(SYNTHETIC_LOANS, 3).flatMap(parse_loan),
        schema="loan_id string, state string, month int, status int",
    )
    result = (
        loan_months.filter(F.col("status") >= 1)
        .groupBy("state")
        .count()
        .orderBy("state")
    )

    # The physical plan shows how Spark will execute it. "Exchange" = shuffle.
    print("\n--- DataFrame physical plan ---")
    result.explain()
    result.show()


def main() -> None:
    """Run both versions, then keep the Spark UI open for inspection."""
    spark = build_session()
    try:
        run_rdd_version(spark)
        run_dataframe_version(spark)
        print("Spark UI:", spark.sparkContext.uiWebUrl)
        # The UI only exists while the session is alive.
        if sys.stdin.isatty():
            input("Press Enter to stop Spark...")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
