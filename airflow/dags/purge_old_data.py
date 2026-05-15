"""### Purge Old Data.

When updating tables is not running. Purges:

- sensor_data_consumer: keep only up to 5 years
- raw_weather: keep only up to 7 days
- normalized_weather: keep only up to 30 days
"""

import logging
import os
import shutil
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, task
from utils.contants import DEFAULT_ARGS

SENSOR_DATA_CONSUMER_PATH = Path(os.environ["SENSOR_DATA_CONSUMER_PATH"])
RAW_WEATHER_TABLE_PATH = Path(os.environ["RAW_WEATHER_TABLE_PATH"])
NORMALIZED_WEATHER_TABLE_PATH = Path(os.environ["NORMALIZED_WEATHER_TABLE_PATH"])

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def _purge_partitioned_table(
    base_path: Path,
    retention_days: int,
) -> None:
    """Delete day partitions older than retention window.

    Assumes structure: reference_year=YYYY/reference_month=MM/reference_day=DD
    """
    cutoff = pendulum.now("UTC").start_of("day").subtract(days=retention_days)

    if not base_path.exists():
        return

    for year_dir in base_path.glob("reference_year=*"):
        year = int(year_dir.name.split("=")[1])

        for month_dir in year_dir.glob("reference_month=*"):
            month = int(month_dir.name.split("=")[1])

            for day_dir in month_dir.glob("reference_day=*"):
                day = int(day_dir.name.split("=")[1])
                partition_date = pendulum.datetime(year, month, day, tz="UTC")
                if partition_date < cutoff:
                    shutil.rmtree(day_dir)
                    logger.info("Deleted partition: %s", day_dir)

            if not any(month_dir.iterdir()):
                month_dir.rmdir()

        if not any(year_dir.iterdir()):
            year_dir.rmdir()

    if not any(base_path.iterdir()):
        base_path.rmdir()


with DAG(
    dag_id=Path(__file__).stem,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="0 2 * * *",
    tags=["purge", "spark"],
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    is_paused_upon_creation=False,
    doc_md=__doc__,
) as dag:
    start = EmptyOperator(task_id="start")

    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed",
    )

    @task
    def purge_sensor_data_consumer() -> PythonOperator:  # noqa: D103
        _purge_partitioned_table(
            SENSOR_DATA_CONSUMER_PATH,
            retention_days=5 * 365,
        )

    @task
    def purge_raw_weather() -> PythonOperator:  # noqa: D103
        _purge_partitioned_table(
            RAW_WEATHER_TABLE_PATH,
            retention_days=7,
        )

    @task
    def purge_normalized_weather() -> PythonOperator:  # noqa: D103
        _purge_partitioned_table(
            NORMALIZED_WEATHER_TABLE_PATH,
            retention_days=30,
        )

    (
        start
        >> [
            purge_sensor_data_consumer(),
            purge_raw_weather(),
            purge_normalized_weather(),
        ]
        >> end
    )
