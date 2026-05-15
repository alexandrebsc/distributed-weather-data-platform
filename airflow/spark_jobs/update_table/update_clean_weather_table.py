"""Clean normalized weather table.

Cleaning is done by:
    - deduplicating
    - removing corrected data
    - filling nulls
"""

import logging
from datetime import datetime
from functools import reduce
from operator import or_
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import avg, coalesce, col
from pyspark.sql.functions import max as spark_max
from pyspark.sql.window import Window
from utils.constants import (
    CLEAN_WEATHER_TABLE_PATH,
    NORMALIZED_WEATHER_TABLE_PATH,
)
from utils.utils import (
    execute_job_safely,
    get_parsed_args,
    get_reference_date_partition_filter,
    insert_handling_small_files,
)

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def job(spark: SparkSession) -> None:
    start_date, end_date = get_parsed_args()

    df_normalized = get_new_normalized(spark, start_date, end_date)
    df_clean = clean_df_normalized(df_normalized)
    insert_new_data_to_table(spark, df_clean)


def get_new_normalized(
    spark: SparkSession,
    start_date: datetime,
    end_date: datetime,
) -> DataFrame:
    df_normalized = (
        spark.read.parquet(NORMALIZED_WEATHER_TABLE_PATH)
        .where(
            col("reference_date").between(
                start_date.strftime("%Y-%m-%d"),
                end_date.strftime("%Y-%m-%d"),
            ),
        )
        .where(
            col("event_timestamp").between(
                start_date.isoformat(),
                end_date.isoformat(),
            ),
        )
    )

    if not Path(CLEAN_WEATHER_TABLE_PATH).exists():
        return df_normalized

    existing_files = (
        spark.read.parquet(CLEAN_WEATHER_TABLE_PATH)
        .where(get_reference_date_partition_filter(start_date, end_date))
        .select("source_file")
        .distinct()
    )

    return df_normalized.join(
        existing_files,
        on="source_file",
        how="left_anti",
    )


def clean_df_normalized(df_normalized: DataFrame) -> DataFrame:
    df_normalized = remove_duplicated_rows(df_normalized)
    df_normalized = remove_corrected_rows(df_normalized)
    return fill_partial_rows(df_normalized)


def remove_duplicated_rows(df: DataFrame) -> DataFrame:
    possible_duplicates_cols = set(df.columns) - {
        "source_file",
        "publish_timestamp",
        "insert_timestamp",
    }
    window_duplicated = Window.partitionBy(*possible_duplicates_cols)

    return (
        df.withColumn(
            "max_publish_timestamp",
            spark_max("publish_timestamp").over(window_duplicated),
        )
        .where(col("max_publish_timestamp") == df.publish_timestamp)
        .drop("max_publish_timestamp")
    )


def remove_corrected_rows(df: DataFrame) -> DataFrame:
    window_id = Window.partitionBy("sensor_id", "event_timestamp")

    return (
        df.withColumn(
            "max_publish_timestamp",
            spark_max("publish_timestamp").over(window_id),
        )
        .where(col("max_publish_timestamp") == df.publish_timestamp)
        .drop("max_publish_timestamp")
    )


def fill_partial_rows(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "partial_data",
        reduce(or_, (col(c).isNull() for c in df.columns)),
    )

    window_5min = (
        Window.partitionBy("sensor_id")
        .orderBy(col("event_timestamp").cast("long"))
        .rangeBetween(
            -5 * 60,
            5 * 60,
        )
    )

    cols_to_fill = [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "cloud_cover",
        "cloud_cover_low",
        "cloud_cover_mid",
        "cloud_cover_high",
    ]

    for c in cols_to_fill:
        df = df.withColumn(
            c,
            coalesce(
                col(c),
                avg(c).over(window_5min),
            ),
        )

    return df


def insert_new_data_to_table(spark: SparkSession, df_clean: DataFrame) -> None:
    logger.info(
        "Inserting clean data to %s partitioned by reference_date",
        CLEAN_WEATHER_TABLE_PATH,
    )

    df_clean.persist()
    if df_clean.head(1) == []:
        logger.info("No new data to insert")
        return

    insert_handling_small_files(
        spark=spark,
        df=df_clean,
        parquet_table_path=CLEAN_WEATHER_TABLE_PATH,
        partitions_col=["reference_year", "reference_month", "reference_day"],
    )


if __name__ == "__main__":
    execute_job_safely(
        app_name=Path(__file__).stem,
        job=job,
    )
