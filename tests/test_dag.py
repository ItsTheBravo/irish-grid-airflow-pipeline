"""Import the DAG into real Airflow. GitHub Actions installs Airflow and requires this test. Elsewhere it's skipped."""
from __future__ import annotations

import os
from pathlib import Path

import pytest

DAGS = Path(__file__).resolve().parent.parent / "dags"
STEPS = ["extract", "check", "load", "summarise"]


def test_airflow_imports_the_dag_with_its_steps_in_order(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AIRFLOW_HOME", str(tmp_path))
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:
        if os.environ.get("REQUIRE_AIRFLOW") == "1":
            raise
        pytest.skip("Airflow isn't installed here")

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    assert list(bag.dags) == ["irish_grid_pipeline"]
    dag = bag.dags["irish_grid_pipeline"]
    assert [task.task_id for task in dag.topological_sort()] == STEPS
    for step, following in zip(STEPS, [*STEPS[1:], None], strict=True):
        task = dag.get_task(step)
        assert task.downstream_task_ids == ({following} if following else set())
        assert task.retries >= 1 and task.on_failure_callback
    # Each run covers a whole day and is due once that day is over
    assert type(dag.timetable).__name__ == "CronDataIntervalTimetable"
