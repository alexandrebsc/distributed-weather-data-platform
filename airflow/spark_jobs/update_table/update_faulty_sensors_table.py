"""Counts partial data hourly by sensors."""

import logging
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, current_timestamp, date_trunc
from utils.constants import (
    CLEAN_WEATHER_TABLE_PATH,
    FAULTY_SENSORS_TABLE_PATH,
)
from utils.utils import execute_job_safely, get_parsed_args, upsert_handling_small_files

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def job(spark: SparkSession) -> None:
    start_date, end_date = get_parsed_args()

    df_clean = get_clean_data_df(spark, start_date, end_date)
    df_faulty = count_partial_data(df_clean)

    upsert_new_data_to_table(spark, df_faulty)


def get_clean_data_df(
    spark: SparkSession,
    start_date: datetime,
    end_date: datetime,
) -> DataFrame:
    return (
        spark.read.parquet(CLEAN_WEATHER_TABLE_PATH)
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


def count_partial_data(df_clean: DataFrame) -> DataFrame:
    return (
        df_clean.where(col("partial_data"))
        .withColumn("event_hour_timestamp", date_trunc("hour", col("event_timestamp")))
        .groupBy(
            "sensor_id",
            "event_hour_timestamp",
            "reference_month",
            "reference_year",
        )
        .agg(count("*").alias("number_of_partial_data"))
        .withColumn("reference_date", date_trunc("month", col("event_hour_timestamp")))
        .withColumn("last_update_timestamp", current_timestamp())
    )


def upsert_new_data_to_table(spark: SparkSession, df_faulty: DataFrame) -> None:
    logger.info(
        "Upserting faulty sensors count to %s",
        FAULTY_SENSORS_TABLE_PATH,
    )

    df_faulty.persist()
    if df_faulty.head(1) == []:
        logger.info("No new data to insert")
        return

    upsert_handling_small_files(
        spark=spark,
        df=df_faulty,
        parquet_table_path=FAULTY_SENSORS_TABLE_PATH,
        partitions_col=["reference_year", "reference_month"],
        id_cols=("sensor_id", "event_hour_timestamp", "reference_date"),
    )


if __name__ == "__main__":
    execute_job_safely(
        app_name=Path(__file__).stem,
        job=job,
    )
