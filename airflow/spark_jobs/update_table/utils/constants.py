"""Spark jobs shared constant values."""

import os

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

RAW_WEATHER_TABLE_PATH = os.environ["RAW_WEATHER_TABLE_PATH"]
NORMALIZED_WEATHER_TABLE_PATH = os.environ["NORMALIZED_WEATHER_TABLE_PATH"]
FAULTY_SENSORS_TABLE_PATH = os.environ["FAULTY_SENSORS_TABLE_PATH"]
CLEAN_WEATHER_TABLE_PATH = os.environ["CLEAN_WEATHER_TABLE_PATH"]
CITIES_HOURLY_WEATHER_TABLE_PATH = os.environ["CITIES_HOURLY_WEATHER_TABLE_PATH"]

SENSOR_DATA_CONSUMER_PATH = os.environ["SENSOR_DATA_CONSUMER_PATH"]
CITIES_CSV_PATH = os.environ["CITIES_CSV_PATH"]

SCHEMA_CITIES = StructType(
    [
        StructField("name", StringType(), nullable=True),
        StructField("country", StringType(), nullable=True),
        StructField("lat", DoubleType(), nullable=True),
        StructField("lon", DoubleType(), nullable=True),
        StructField("elevation", DoubleType(), nullable=True),
        StructField("id", IntegerType(), nullable=True),
        StructField("file", StringType(), nullable=True),
    ],
)
