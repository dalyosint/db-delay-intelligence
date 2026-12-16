"""Bronze job: archive Parquet files in the volume -> workspace.db_bronze.bronze_stops (Delta).

Bronze keeps the data as it arrives. It only:
  * drops duplicate stops (same `id`) inside a load,
  * adds bookkeeping columns: source_month, _source_file, _ingested_at,
  * writes one month at a time, replacing only that month, so re-runs are safe.

Cleaning (types, bad delays, missing station names) happens later in dbt silver.

On Databricks (serverless):
    python bronze_stops.py --months 2026-11

Locally on a sample, writing Parquet instead of a Delta table:
    python -m spark.bronze_stops --months 2026-11 \
        --source data/raw/archive/spark --local-output data/bronze/stops
"""

from __future__ import annotations

import argparse
import logging
import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

DEFAULT_SOURCE = "/Volumes/workspace/db_bronze/raw/archive"
DEFAULT_TABLE = "workspace.db_bronze.bronze_stops"
MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
PARTITION_COL = "source_month"

log = logging.getLogger("bronze_stops")


def read_month(spark: SparkSession, source_dir: str, month: str) -> DataFrame:
    """Read one month's archive file, keeping the file path it came from."""
    path = f"{source_dir.rstrip('/')}/data-{month}.parquet"
    df = spark.read.parquet(path)
    # _metadata is only resolvable on the file-source DataFrame, so take it right away.
    return df.withColumn("_source_file", F.col("_metadata.file_path"))


def to_bronze(df: DataFrame, month: str) -> DataFrame:
    """Dedupe by stop id and add bookkeeping columns."""
    if not MONTH_RE.match(month):
        raise ValueError(f"month must look like YYYY-MM, got {month!r}")
    return (
        df.dropDuplicates(["id"])
        .withColumn(PARTITION_COL, F.lit(month))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def write_delta(df: DataFrame, table: str, month: str) -> None:
    """Write to a Delta table, replacing only this month's rows."""
    spark = df.sparkSession
    writer = df.write.format("delta").mode("overwrite").partitionBy(PARTITION_COL)
    if spark.catalog.tableExists(table):
        writer = writer.option("replaceWhere", f"{PARTITION_COL} = '{month}'")
    writer.saveAsTable(table)


def write_local(df: DataFrame, output: str) -> None:
    """Write Parquet partitioned by month, replacing only the months in df (local runs, tests, CI)."""
    df.sparkSession.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    df.write.mode("overwrite").partitionBy(PARTITION_COL).parquet(output)


def run(
    spark: SparkSession,
    months: list[str],
    source: str = DEFAULT_SOURCE,
    table: str = DEFAULT_TABLE,
    local_output: str | None = None,
) -> dict[str, int]:
    """Load each month and return rows written per month."""
    written: dict[str, int] = {}
    for month in sorted(set(months)):
        # No .cache(): Databricks serverless doesn't support it. Count from what was written.
        bronze = to_bronze(read_month(spark, source, month), month)
        if local_output:
            write_local(bronze, local_output)
            result = spark.read.parquet(local_output)
        else:
            write_delta(bronze, table, month)
            result = spark.table(table)
        rows = result.where(F.col(PARTITION_COL) == month).count()
        written[month] = rows
        log.info("%s: wrote %s rows to %s", month, f"{rows:,}", local_output or table)
    return written


def main(argv: list[str] | None = None) -> dict[str, int]:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--months", nargs="+", required=True, help="months to load, as YYYY-MM")
    parser.add_argument("--source", default=DEFAULT_SOURCE, help="folder with data-YYYY-MM.parquet")
    parser.add_argument("--table", default=DEFAULT_TABLE, help="target Delta table")
    parser.add_argument("--local-output", help="write Parquet here instead of a Delta table")
    args = parser.parse_args(argv)

    bad = [m for m in args.months if not MONTH_RE.match(m)]
    if bad:
        parser.error(f"months must look like YYYY-MM: {', '.join(bad)}")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    builder = SparkSession.builder.appName("bronze_stops")
    if args.local_output:
        # Local runs only; on Databricks this file runs on its own, without the repo's packages.
        from spark.local_java import use_spark_java

        use_spark_java()
        builder = builder.master("local[4]").config("spark.driver.memory", "3g")
    spark = builder.getOrCreate()
    return run(spark, args.months, args.source, args.table, args.local_output)


if __name__ == "__main__":
    main()
