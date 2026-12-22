"""One Airflow run per day: extract, check, load, summarise. A bad day stops at the check and raises an alert."""
from __future__ import annotations

import datetime as dt
from typing import Any

from airflow.sdk import CronDataIntervalTimetable, dag, get_current_context, task

from irish_grid_pipeline import DAG_ID
from irish_grid_pipeline.alerts import alert_on_failure
from irish_grid_pipeline.config import FIRST_DAY, LAST_DAY
from irish_grid_pipeline.extract import extract_day
from irish_grid_pipeline.validate import check_staged_file
from irish_grid_pipeline.warehouse import load_day, summarise_day


def _midnight_utc(day: str) -> dt.datetime:
    return dt.datetime.fromisoformat(day).replace(tzinfo=dt.UTC)


def _day() -> str:
    """The day this run covers. Never "today", so a rerun always works on the same day."""
    return str(get_current_context()["ds"])


@dag(
    dag_id=DAG_ID,
    description="Irish electricity and weather, one day per run. Covers 90 days of saved data, so nothing is scheduled after that.",
    # A run covers one whole UTC day and is due once that day is over. A plain "@daily" in Airflow 3 is due as the day starts.
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=_midnight_utc(FIRST_DAY),
    end_date=_midnight_utc(LAST_DAY),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": dt.timedelta(seconds=10),
        "retry_exponential_backoff": 2.0,
        "max_retry_delay": dt.timedelta(minutes=2),
        "on_failure_callback": alert_on_failure,
    },
    tags=["electricity", "weather", "ireland"],
)
def one_day() -> None:
    @task(retries=3)
    def extract() -> str:
        return str(extract_day(_day()))

    # One retry covers a file or database glitch. Bad data fails again and stops the day here
    @task(retries=1, retry_delay=dt.timedelta(seconds=2))
    def check(staged_path: str) -> dict[str, Any]:
        return check_staged_file(staged_path, asked_for=_day())

    @task
    def load(checked: dict[str, Any]) -> dict[str, Any]:
        return load_day(checked["staged_path"], asked_for=_day(), sha256=checked["sha256"])

    @task
    def summarise(loaded: dict[str, Any]) -> dict[str, Any]:
        return summarise_day(loaded["obs_date"], run_id=str(get_current_context()["run_id"]))

    summarise(load(check(extract())))


one_day()
