"""### Update Raw Weather Table.

Loads consumer weather files data into parquet table 'raw_weather'.
"""

from pathlib import Path

from airflow.sdk import DAG
from update_table.jobs.dag_generator import get_dag

dag: DAG = get_dag(
    dag_name=Path(__file__).stem,
    tags=["weather", "bronze"],
    doc=__doc__,
)
