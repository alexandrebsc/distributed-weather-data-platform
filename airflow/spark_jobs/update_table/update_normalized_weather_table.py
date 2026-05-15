"""Normalize weather raw data."""

import logging
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    broadcast,
    coalesce,
    col,
    timestamp_seconds,
    to_timestamp,
)
from utils.constants import (
    CITIES_CSV_PATH,
    NORMALIZED_WEATHER_TABLE_PATH,
    RAW_WEATHER_TABLE_PATH,
    SCHEMA_CITIES,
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

    df_raw = get_new_raw_data(spark, start_date, end_date)
    df_normalized = normalize_raw_data(spark, df_raw)
    insert_new_data_to_table(spark, df_normalized)


def get_new_raw_data(
    spark: SparkSession,
    start_date: datetime,
    end_date: datetime,
) -> DataFrame:
    df_raw = (
        spark.read.parquet(RAW_WEATHER_TABLE_PATH)
        .where(
            col("reference_date").between(
                start_date.strftime("%Y-%m-%d"),
                end_date.strftime("%Y-%m-%d"),
            ),
        )
        .where(
            coalesce(
                timestamp_seconds(col("unix_timestamp")),
                to_timestamp(col("iso_timestamp")),
            ).between(
                start_date.isoformat(),
                end_date.isoformat(),
            ),
        )
    )

    if not Path(NORMALIZED_WEATHER_TABLE_PATH).exists():
        return df_raw

    existing_files = (
        spark.read.parquet(NORMALIZED_WEATHER_TABLE_PATH)
        .where(get_reference_date_partition_filter(start_date, end_date))
        .select("source_file")
        .distinct()
    )

    return df_raw.join(
        existing_files,
        on="source_file",
        how="left_anti",
    )


def normalize_raw_data(spark: SparkSession, df_raw: DataFrame) -> DataFrame:
    df_cities = spark.read.csv(
        CITIES_CSV_PATH,
        header=True,
        schema=SCHEMA_CITIES,
    )

    df_raw_city_by_id = df_raw.filter(col("city_id").isNotNull()).join(
        broadcast(df_cities),
        df_cities.id == df_raw.city_id,
        "inner",
    )

    df_raw_city_by_name = df_raw.filter(col("city_name").isNotNull()).join(
        broadcast(df_cities),
        df_cities.name == df_raw.city_name,
        "inner",
    )

    return df_raw_city_by_id.unionByName(df_raw_city_by_name).select(
        df_raw.sensor_id,
        df_raw.publish_timestamp,
        coalesce(df_cities.name, df_raw.city_name).alias("city_name"),
        coalesce(
            timestamp_seconds(df_raw.unix_timestamp),
            to_timestamp(df_raw.iso_timestamp),
        ).alias("event_timestamp"),
        df_raw.temperature_2m,
        df_raw.relative_humidity_2m,
        df_raw.precipitation,
        df_raw.rain,
        df_raw.cloud_cover,
        df_raw.cloud_cover_low,
        df_raw.cloud_cover_mid,
        df_raw.cloud_cover_high,
        df_raw.source_file,
        df_raw.insert_timestamp,
        df_raw.reference_date,
        df_raw.reference_day,
        df_raw.reference_month,
        df_raw.reference_year,
    )


def insert_new_data_to_table(spark: SparkSession, df_normalized: DataFrame) -> None:
    logger.info(
        "Inserting normalized data to %s partitioned by reference_date",
        NORMALIZED_WEATHER_TABLE_PATH,
    )

    df_normalized.persist()
    if df_normalized.head(1) == []:
        logger.info("No new data to insert")
        return

    insert_handling_small_files(
        spark=spark,
        df=df_normalized,
        parquet_table_path=NORMALIZED_WEATHER_TABLE_PATH,
        partitions_col=["reference_year", "reference_month", "reference_day"],
    )


if __name__ == "__main__":
    execute_job_safely(
        app_name=Path(__file__).stem,
        job=job,
    )
