"""A utility function that generates a templated DAG that runs a Spark job."""

import pendulum
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from update_table.jobs.params import (
    FETCH_DATE_PARAMS_DICT,
    resolve_parms,
)
from utils.contants import DEFAULT_ARGS


def get_dag(
    dag_name: str,
    tags: list[str],
    doc: str,
) -> DAG:
    """Return a DAG that runs a Spark job."""
    doc += "\nSupports optional fetch window override via params."

    with DAG(
        dag_id=dag_name,
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        schedule=None,
        tags=["spark", "update_table", *tags],
        catchup=False,
        default_args=DEFAULT_ARGS,
        params=FETCH_DATE_PARAMS_DICT,
        is_paused_upon_creation=False,
        doc_md=doc,
    ) as dag:
        start = EmptyOperator(task_id="start")
        end = EmptyOperator(
            task_id="end",
            trigger_rule="none_failed",
        )

        resolve_parms_task = resolve_parms()

        submit_pyspark_job = SparkSubmitOperator(
            task_id="submit_pyspark_job",
            conn_id="spark_default",
            application=f"./spark_jobs/update_table/{dag_name}.py",
            name=dag_name,
            executor_cores=1,
            num_executors=1,
            application_args=[
                resolve_parms_task["start"],
                resolve_parms_task["end"],
            ],
            verbose=True,
        )

        start >> resolve_parms_task >> submit_pyspark_job >> end

        return dag
