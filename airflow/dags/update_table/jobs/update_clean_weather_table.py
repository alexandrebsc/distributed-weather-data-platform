"""### Update Clean Weather Table.

Clean data from parquet table 'normalized_weather' into 'clean_weather'.
"""

from pathlib import Path

from airflow.sdk import DAG
from update_table.jobs.dag_generator import get_dag

dag: DAG = get_dag(
    dag_name=Path(__file__).stem,
    tags=["weather", "silver"],
    doc=__doc__,
)
