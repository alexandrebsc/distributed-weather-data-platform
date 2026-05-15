"""### Update Normalized Weather Table.

Normalize schema from parquet table 'raw_weather' into 'normalized_weather'.
"""

from pathlib import Path

from airflow.sdk import DAG
from update_table.jobs.dag_generator import get_dag

dag: DAG = get_dag(
    dag_name=Path(__file__).stem,
    tags=["weather", "silver"],
    doc=__doc__,
)
