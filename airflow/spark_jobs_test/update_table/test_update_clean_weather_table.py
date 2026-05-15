"""Test `spark_jobs/update_table/update_clean_weather_table.py`."""

from pyspark.sql import Row, SparkSession
from update_table.update_clean_weather_table import (
    fill_partial_rows,
    remove_corrected_rows,
    remove_duplicated_rows,
)


def test_remove_duplicated_rows_keeps_latest_publish(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            Row(
                sensor_id=1,
                event_timestamp="2024-01-01T00:00:00",
                publish_timestamp=1,
            ),
            Row(
                sensor_id=1,
                event_timestamp="2024-01-01T00:00:00",
                publish_timestamp=2,
            ),
        ],
    )

    result = remove_duplicated_rows(df)
    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["publish_timestamp"] == 2  # noqa: PLR2004


def test_remove_corrected_rows_keeps_latest_per_sensor_event(
    spark: SparkSession,
) -> None:
    df = spark.createDataFrame(
        [
            Row(
                sensor_id=1,
                event_timestamp="2024-01-01T00:00:00",
                publish_timestamp=1,
            ),
            Row(
                sensor_id=1,
                event_timestamp="2024-01-01T00:00:00",
                publish_timestamp=3,
            ),
        ],
    )

    result = remove_corrected_rows(df)
    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["publish_timestamp"] == 3  # noqa: PLR2004


def test_fill_partial_rows_marks_partial_and_fills_nulls(spark: SparkSession) -> None:
    df = spark.createDataFrame(
        [
            Row(
                sensor_id=1,
                event_timestamp=1,
                temperature_2m=None,
                relative_humidity_2m=50.0,
                precipitation=0.0,
                rain=0.0,
                cloud_cover=10.0,
                cloud_cover_low=5.0,
                cloud_cover_mid=5.0,
                cloud_cover_high=0.0,
            ),
            Row(
                sensor_id=1,
                event_timestamp=2,
                temperature_2m=20.0,
                relative_humidity_2m=60.0,
                precipitation=0.0,
                rain=0.0,
                cloud_cover=20.0,
                cloud_cover_low=10.0,
                cloud_cover_mid=5.0,
                cloud_cover_high=5.0,
            ),
        ],
    )

    result = fill_partial_rows(df).orderBy("event_timestamp")
    rows = result.collect()

    assert rows[0]["partial_data"] is True
    assert rows[0]["temperature_2m"] is not None
