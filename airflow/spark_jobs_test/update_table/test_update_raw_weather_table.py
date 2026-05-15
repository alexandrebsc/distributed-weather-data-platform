"""Test `spark_jobs/update_table/update_raw_weather_table.py`."""

import os
from datetime import UTC, datetime

import pytest
import update_table.update_raw_weather_table as module
from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import lit
from update_table.update_raw_weather_table import get_paths


def test_enchance_df_weather_adds_columns(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    df = spark.createDataFrame([("dummy",)], ["dummy_col"])

    monkeypatch.setattr(
        module,
        "input_file_name",
        lambda: lit("path/year=2000/month=01/day=02/file.parquet"),
    )

    result = module.enchance_df_weather(df).collect()[0]

    assert result.reference_year == 2000  # noqa: PLR2004
    assert result.reference_month == 1
    assert result.reference_day == 2  # noqa: PLR2004
    assert result.insert_timestamp is not None


def test_get_paths_returns_existing_paths(
    tmp_path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base = tmp_path / "data"
    path = base / "year=2000" / "month=01" / "day=02" / "hour=03"
    path.mkdir(parents=True)

    monkeypatch.setattr(
        "update_table.update_raw_weather_table.SENSOR_DATA_CONSUMER_PATH",
        str(base),
    )

    paths = get_paths(
        start_date=datetime(2000, 1, 2, 3, tzinfo=UTC),
        end_date=datetime(2000, 1, 2, 3, tzinfo=UTC),
    )

    assert len(paths) == 1
    assert str(path) in paths


def test_get_paths_exits_when_no_paths_found(
    tmp_path: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base = tmp_path / "data"
    base.mkdir()

    monkeypatch.setattr(
        "spark_jobs.update_table.update_raw_weather_table.SENSOR_DATA_CONSUMER_PATH",
        str(base),
    )

    with pytest.raises(SystemExit) as exc:
        get_paths(
            start_date=datetime(2000, 1, 2, 3, tzinfo=UTC),
            end_date=datetime(2000, 1, 2, 3, tzinfo=UTC),
        )

    assert exc.value.code == os.EX_NOINPUT
