"""A utility script with shared params configurations."""

from datetime import datetime, timedelta
from typing import Any

from airflow.sdk import Param, task

FETCH_START_DATE_PARAM = "fetch_start_date"
FETCH_END_DATE_PARAM = "fetch_end_date"

FETCH_DATE_PARAMS_DICT = {
    FETCH_START_DATE_PARAM: Param(
        default=None,
        type=["null", "string"],
        format="date-time",
        description="Optional. Defaults to 3 hours before end date.",
    ),
    FETCH_END_DATE_PARAM: Param(
        default=None,
        type=["null", "string"],
        format="date-time",
        description="Optional. Defaults to Airflow logical_date.",
    ),
}


@task
def resolve_parms(
    params: dict[str, Any] | None = None,
    logical_date: datetime | None = None,
) -> dict[str, str]:
    """Resolve params."""
    end_param = params.get(FETCH_END_DATE_PARAM)
    end_dt = datetime.fromisoformat(end_param) if end_param else logical_date

    start_param = params.get(FETCH_START_DATE_PARAM)
    start_dt = (
        datetime.fromisoformat(start_param)
        if start_param
        else end_dt - timedelta(hours=3)
    )

    return {
        "start": start_dt.isoformat(),
        "end": end_dt.isoformat(),
    }
