"""### Update Hourly Weather Table.

Aggregate data from parquet table 'clean_weather' into 'cities_hourly_weather_table'.
"""

from pathlib import Path

from airflow.sdk import DAG
from update_table.jobs.dag_generator import get_dag

dag: DAG = get_dag(
    dag_name=Path(__file__).stem,
    tags=["weather", "gold"],
    doc=__doc__,
)
