"""Test `spark_jobs/update_table/update_faulty_sensors_table.py`."""

from datetime import UTC, datetime

from pyspark.sql import Row, SparkSession
from update_table.update_faulty_sensors_table import count_partial_data


def test_count_partial_data(spark: SparkSession) -> None:
    data = [
        Row(
            sensor_id=1,
            event_timestamp=datetime(2024, 1, 1, 10, 0, tzinfo=UTC),
            reference_month=1,
            reference_year=2024,
            partial_data=True,
        ),
        Row(
            sensor_id=1,
            event_timestamp=datetime(2024, 1, 1, 10, 30, tzinfo=UTC),
            reference_month=1,
            reference_year=2024,
            partial_data=True,
        ),
        Row(
            sensor_id=1,
            event_timestamp=datetime(2024, 1, 1, 11, 0, tzinfo=UTC),
            reference_month=1,
            reference_year=2024,
            partial_data=False,
        ),
    ]

    df = spark.createDataFrame(data)
    result = count_partial_data(df).collect()

    assert len(result) == 1
    assert result[0].number_of_partial_data == 2  # noqa: PLR2004
