"""Utility functions for update table jobs."""

import logging
import sys
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import broadcast, col

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def get_parsed_args() -> tuple[datetime, datetime]:
    start_date = datetime.fromisoformat(sys.argv[1])
    end_date = datetime.fromisoformat(sys.argv[2])
    return (start_date, end_date)


def execute_job_safely(app_name: str, job: Callable[[SparkSession], None]) -> None:
    start_date, end_date = get_parsed_args()
    logger.info("Params:\n\tSTART_DATE=%s\n\tEND_DATE=%s", start_date, end_date)
    if start_date > end_date:
        msg = "START_DATE should be equal or lower to END_DATE."
        raise ValueError(msg)

    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        job(spark)
    finally:
        spark.stop()


def get_reference_date_partition_filter(start: datetime, end: datetime) -> Column:
    current = start
    condition = None

    while current <= end:
        day_condition = (
            (col("reference_year") == current.year)
            & (col("reference_month") == current.month)
            & (col("reference_day") == current.day)
        )

        condition = day_condition if condition is None else condition | day_condition

        current += timedelta(days=1)

    return condition


def insert_handling_small_files(
    spark: SparkSession,
    df: DataFrame,
    parquet_table_path: str,
    partitions_col: Iterable[str],
    target_rows_per_file: int = 1_000_000,
) -> None:

    partitions_col = list(partitions_col)

    existing_partition_data = _get_df_existing_partitions(
        spark,
        df,
        parquet_table_path,
        partitions_col,
    )

    if existing_partition_data is not None:
        df = existing_partition_data.unionByName(df)

    _write_with_small_file_handling(
        df,
        parquet_table_path,
        partitions_col,
        target_rows_per_file,
    )


def upsert_handling_small_files(  # noqa: PLR0913
    spark: SparkSession,
    df: DataFrame,
    parquet_table_path: str,
    partitions_col: Iterable[str],
    id_cols: Iterable[str],
    target_rows_per_file: int = 1_000_000,
) -> None:
    partitions_col = list(partitions_col)
    id_cols = list(id_cols)

    existing_partition_data = _get_df_existing_partitions(
        spark,
        df,
        parquet_table_path,
        partitions_col,
    )

    if existing_partition_data is not None:
        incoming_ids = df.select(*id_cols).distinct()

        existing_without_conflicts = existing_partition_data.join(
            incoming_ids,
            on=id_cols,
            how="left_anti",
        )

        df = existing_without_conflicts.unionByName(df)

    _write_with_small_file_handling(
        df,
        parquet_table_path,
        partitions_col,
        target_rows_per_file,
    )


def _get_df_existing_partitions(
    spark: SparkSession,
    df: DataFrame,
    parquet_table_path: str,
    partitions_col: Iterable[str],
) -> DataFrame | None:
    partitions_col = list(partitions_col)

    if not Path(parquet_table_path).exists():
        return None

    new_partitions = df.select(*partitions_col).distinct()

    existing_df = spark.read.parquet(parquet_table_path)

    return existing_df.join(
        broadcast(new_partitions),
        on=partitions_col,
        how="inner",
    )


def _write_with_small_file_handling(
    df: DataFrame,
    parquet_table_path: str,
    partitions_col: Iterable[str],
    target_rows_per_file: int,
) -> None:
    partitions_col = list(partitions_col)

    df.persist()
    num_partitions = max(
        1,
        df.count() // target_rows_per_file,
    )

    (
        df.repartition(num_partitions, *partitions_col)
        .write.mode("overwrite")
        .partitionBy(*partitions_col)
        .option("maxRecordsPerFile", target_rows_per_file)
        .option("partitionOverwriteMode", "dynamic")
        .parquet(parquet_table_path)
    )

    df.unpersist()
