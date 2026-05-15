"""Loads raw data files into a parquet table."""

import logging
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col,
    concat_ws,
    current_timestamp,
    day,
    input_file_name,
    month,
    regexp_extract,
    to_date,
    year,
)
from utils.constants import (
    RAW_WEATHER_TABLE_PATH,
    SENSOR_DATA_CONSUMER_PATH,
)
from utils.utils import execute_job_safely, get_parsed_args, insert_handling_small_files

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def job(spark: SparkSession) -> None:
    start_date, end_date = get_parsed_args()

    paths = get_paths(start_date, end_date)
    df_weather = spark.read.option("mergeSchema", "true").parquet(*paths)
    df_weather = enchance_df_weather(df_weather)

    insert_new_data_to_weather_table(
        spark=spark,
        new_data_df=df_weather,
    )


def get_paths(
    start_date: datetime,
    end_date: datetime,
) -> list:
    base_path = Path(SENSOR_DATA_CONSUMER_PATH)
    paths = []
    current = start_date
    while current <= end_date:
        hour_path = (
            base_path
            / f"year={current:%Y}"
            / f"month={current:%m}"
            / f"day={current:%d}"
            / f"hour={current:%H}"
        )
        logger.info("Loading from %s ...", hour_path)

        if hour_path.exists():
            paths.append(str(hour_path))
        else:
            logger.warning("Missing path: %s", hour_path)
        current += timedelta(hours=1)

    if not paths:
        logger.warning("No parquet file available from %s to %s.", start_date, end_date)
        sys.exit(os.EX_NOINPUT)
    return paths


def enchance_df_weather(df_weather: DataFrame) -> DataFrame:
    return (
        df_weather.withColumn("insert_timestamp", current_timestamp())
        .withColumn("source_file", input_file_name())
        .withColumn(
            "reference_date",
            to_date(
                concat_ws(
                    "-",
                    regexp_extract(col("source_file"), r"year=([0-9]{4})", 1),
                    regexp_extract(col("source_file"), r"month=([0-9]{2})", 1),
                    regexp_extract(col("source_file"), r"day=([0-9]{2})", 1),
                ),
            ),
        )
        .withColumn("reference_day", day(col("reference_date")))
        .withColumn("reference_month", month(col("reference_date")))
        .withColumn("reference_year", year(col("reference_date")))
    )


def insert_new_data_to_weather_table(
    spark: SparkSession,
    new_data_df: DataFrame,
) -> None:
    if Path(RAW_WEATHER_TABLE_PATH).exists():
        existing_files = (
            spark.read.parquet(RAW_WEATHER_TABLE_PATH).select("source_file").distinct()
        )
        new_data_df = new_data_df.join(
            existing_files,
            on="source_file",
            how="left_anti",
        )

    new_data_df.persist()
    if new_data_df.head(1) == []:
        logger.info("No new files to insert")
        return

    new_files = [
        row.source_file
        for row in new_data_df.select("source_file").distinct().collect()
    ]
    logger.info("Inserting to `%s`: %s", RAW_WEATHER_TABLE_PATH, ", ".join(new_files))

    insert_handling_small_files(
        spark=spark,
        df=new_data_df,
        parquet_table_path=RAW_WEATHER_TABLE_PATH,
        partitions_col=["reference_year", "reference_month", "reference_day"],
    )


if __name__ == "__main__":
    execute_job_safely(
        app_name=Path(__file__).stem,
        job=job,
    )
