"""Test `spark_jobs/update_table/update_cities_hourly_weather_table.py`."""

from datetime import UTC, datetime

from pyspark.sql import Row, SparkSession
from update_table.update_cities_hourly_weather_table import agg_hourly


def test_agg_hourly_basic(spark: SparkSession) -> None:
    data = [
        Row(
            city_name="A",
            event_timestamp=datetime(2024, 1, 1, 10, 15, tzinfo=UTC),
            reference_month=1,
            reference_year=2024,
            partial_data=True,
            temperature_2m=10.0,
            relative_humidity_2m=50.0,
            precipitation=1.0,
            rain=0.5,
            cloud_cover=20.0,
            cloud_cover_low=10.0,
            cloud_cover_mid=5.0,
            cloud_cover_high=2.0,
        ),
        Row(
            city_name="A",
            event_timestamp=datetime(2024, 1, 1, 10, 45, tzinfo=UTC),
            reference_month=1,
            reference_year=2024,
            partial_data=False,
            temperature_2m=20.0,
            relative_humidity_2m=60.0,
            precipitation=2.0,
            rain=1.5,
            cloud_cover=40.0,
            cloud_cover_low=20.0,
            cloud_cover_mid=10.0,
            cloud_cover_high=4.0,
        ),
    ]

    df = spark.createDataFrame(data)
    result = agg_hourly(df).collect()[0]

    assert result.city_name == "A"
    assert result.number_of_partial_data == 1
    assert result.avg_temperature_2m == 15.0  # noqa: PLR2004
    assert result.max_temperature_2m == 20.0  # noqa: PLR2004
    assert result.min_temperature_2m == 10.0  # noqa: PLR2004
