"""Test `spark_jobs/update_table/update_normalized_weather_table.py`."""

from datetime import datetime

import pytest
from pyspark.sql import Row, SparkSession
from pyspark.sql.readwriter import DataFrameReader
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from update_table.update_normalized_weather_table import normalize_raw_data


def test_normalize_raw_data_joins_city_and_creates_event_timestamp(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    df_raw = spark.createDataFrame(
        [
            Row(
                sensor_id=1,
                publish_timestamp=datetime(2000, 1, 1),  # noqa: DTZ001
                city_id=1,
                city_name=None,
                unix_timestamp=1000,
                iso_timestamp=None,
                temperature_2m=20.0,
                relative_humidity_2m=50.0,
                precipitation=0.0,
                rain=0.0,
                cloud_cover=10.0,
                cloud_cover_low=5.0,
                cloud_cover_mid=3.0,
                cloud_cover_high=2.0,
                source_file="file1",
                insert_timestamp=datetime(2000, 1, 1),  # noqa: DTZ001
                reference_date=datetime(2000, 1, 1),  # noqa: DTZ001
                reference_day=1,
                reference_month=1,
                reference_year=2024,
            ),
        ],
        StructType(
            [
                StructField("sensor_id", StringType()),
                StructField("publish_timestamp", StringType()),
                StructField("city_id", IntegerType()),
                StructField("city_name", StringType()),
                StructField("unix_timestamp", LongType()),
                StructField("iso_timestamp", StringType()),
                StructField("temperature_2m", DoubleType()),
                StructField("relative_humidity_2m", DoubleType()),
                StructField("precipitation", DoubleType()),
                StructField("rain", DoubleType()),
                StructField("cloud_cover", DoubleType()),
                StructField("cloud_cover_low", DoubleType()),
                StructField("cloud_cover_mid", DoubleType()),
                StructField("cloud_cover_high", DoubleType()),
                StructField("source_file", StringType()),
                StructField("insert_timestamp", TimestampType()),
                StructField("reference_date", DateType()),
                StructField("reference_day", IntegerType()),
                StructField("reference_month", IntegerType()),
                StructField("reference_year", IntegerType()),
            ]
        ),
    )

    df_cities = spark.createDataFrame([Row(id=1, name="CityA")])
    monkeypatch.setattr(
        DataFrameReader,
        "csv",
        lambda _self, *_, **__: df_cities,
    )

    result = normalize_raw_data(spark, df_raw)
    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["city_name"] == "CityA"
    assert rows[0]["event_timestamp"] is not None
