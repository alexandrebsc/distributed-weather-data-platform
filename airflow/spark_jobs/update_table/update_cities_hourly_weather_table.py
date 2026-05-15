"""Aggregate weather clean data hourly by city."""

import logging
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count_if,
    current_timestamp,
    date_trunc,
)
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import min as spark_min
from utils.constants import (
    CITIES_HOURLY_WEATHER_TABLE_PATH,
    CLEAN_WEATHER_TABLE_PATH,
)
from utils.utils import execute_job_safely, get_parsed_args, upsert_handling_small_files

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def job(spark: SparkSession) -> None:
    start_date, end_date = get_parsed_args()

    df_clean = get_clean_data_df(spark, start_date, end_date)
    df_cities_hourly_weather = agg_hourly(df_clean)

    upsert_new_data_to_table(spark, df_cities_hourly_weather)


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


def agg_hourly(df_clean: DataFrame) -> DataFrame:
    metric_cols = [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "cloud_cover",
        "cloud_cover_low",
        "cloud_cover_mid",
        "cloud_cover_high",
    ]

    aggs = [count_if(col("partial_data")).alias("number_of_partial_data")]

    for c in metric_cols:
        aggs.extend(
            [
                avg(c).alias(f"avg_{c}"),
                spark_max(c).alias(f"max_{c}"),
                spark_min(c).alias(f"min_{c}"),
            ],
        )

    return (
        df_clean.withColumn(
            "event_hour_timestamp",
            date_trunc("hour", col("event_timestamp")),
        )
        .groupBy(
            "city_name",
            "event_hour_timestamp",
            "reference_month",
            "reference_year",
        )
        .agg(*aggs)
        .withColumn("reference_date", date_trunc("month", col("event_hour_timestamp")))
        .withColumn("last_update_timestamp", current_timestamp())
    )


def upsert_new_data_to_table(
    spark: SparkSession,
    df_cities_hourly_weather: DataFrame,
) -> None:
    logger.info(
        "Upserting cities hourly weather to %s",
        CITIES_HOURLY_WEATHER_TABLE_PATH,
    )

    df_cities_hourly_weather.persist()
    if df_cities_hourly_weather.head(1) == []:
        logger.info("No new data to insert")
        return

    upsert_handling_small_files(
        spark=spark,
        df=df_cities_hourly_weather,
        parquet_table_path=CITIES_HOURLY_WEATHER_TABLE_PATH,
        partitions_col=["reference_year", "reference_month"],
        id_cols=("city_name", "event_hour_timestamp", "reference_date"),
    )


if __name__ == "__main__":
    execute_job_safely(
        app_name=Path(__file__).stem,
        job=job,
    )
