"""### Update Faulty Sensors Table.

Process data from parquet table 'normalized_weather' to identify faulty sensor.
And populate the parquet table 'faulty_sensor' with that information.
"""

from pathlib import Path

from airflow.sdk import DAG
from update_table.jobs.dag_generator import get_dag

dag: DAG = get_dag(
    dag_name=Path(__file__).stem,
    tags=["sensors", "gold"],
    doc=__doc__,
)
