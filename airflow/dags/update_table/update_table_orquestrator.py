"""### Update Table Orquestrator.

Orquestrate updating tables with weather data. The following dags are triggered:

- update_raw_weather_table
- update_normalized_weather_table
- update_faulty_sensors_table
- update_clean_weather_table
- update_cities_hourly_weather_table

Supports optional fetch window override via params.
"""

from pathlib import Path

import pendulum
from airflow.models.dagrun import DagRun
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, task
from update_table.jobs.params import FETCH_DATE_PARAMS_DICT
from utils.contants import DEFAULT_ARGS

with DAG(
    dag_id=Path(__file__).stem,
    start_date=pendulum.datetime(2026, 1, 1, 3, tz="UTC"),
    schedule="*/15 * * * *",
    tags=["update_table", "orquestrator"],
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params=FETCH_DATE_PARAMS_DICT,
    is_paused_upon_creation=False,
    doc_md=__doc__,
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(
        task_id="end",
        trigger_rule="none_failed",
    )

    hourly_jobs_entry = EmptyOperator(task_id="hourly_jobs_entry")

    @task.branch(task_id="branch_execute_every_1h")
    def branch_execute_every_1h(
        logical_date: pendulum.DateTime | None = None,
        dag_run: DagRun | None = None,
    ) -> str:
        """Branch to end if not a whole hour or manual execution."""
        if dag_run.run_type == "manual" or logical_date.minute == 0:
            return hourly_jobs_entry.task_id
        return end.task_id

    def _get_trigger_task(dag_id: str) -> TriggerDagRunOperator:
        return TriggerDagRunOperator(
            task_id=f"trigger_{dag_id}",
            trigger_dag_id=dag_id,
            wait_for_completion=True,
            conf="{{ params | tojson }}",
            logical_date="{{ logical_date }}",
            reset_dag_run=True,
        )

    upd_raw_weather = _get_trigger_task("update_raw_weather_table")
    upd_normalized_weather = _get_trigger_task("update_normalized_weather_table")
    upd_clean_weather = _get_trigger_task("update_clean_weather_table")
    upd_faulty_sensors = _get_trigger_task("update_faulty_sensors_table")
    upd_cities_hourly_weather = _get_trigger_task("update_cities_hourly_weather_table")

    start >> upd_raw_weather >> branch_execute_every_1h() >> [hourly_jobs_entry, end]

    (
        hourly_jobs_entry
        >> upd_normalized_weather
        >> upd_clean_weather
        >> [upd_cities_hourly_weather, upd_faulty_sensors]
        >> end
    )
