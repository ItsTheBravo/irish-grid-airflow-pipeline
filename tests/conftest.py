from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from irish_grid_pipeline.config import FIRST_DAY, LAST_DAY
from irish_grid_pipeline.extract import extract_day
from irish_grid_pipeline.validate import check_staged_file
from irish_grid_pipeline.warehouse import load_day, summarise_day


def run_day(day: str, folder: Path, url: str | None = None, change: Callable[[dict[str, Any]], None] | None = None) -> None:
    """The pipeline's four steps for one day, without Airflow. A test can change the data as it arrives."""
    staged = extract_day(day, staging_root=folder)
    if change:
        payload = json.loads(staged.read_text(encoding="utf-8"))
        change(payload)
        staged.write_text(json.dumps(payload), encoding="utf-8")
    checked = check_staged_file(staged, asked_for=day)
    load_day(staged, asked_for=day, sha256=checked["sha256"], url=url)
    summarise_day(day, run_id="test", url=url)


@pytest.fixture(autouse=True)
def own_folder_and_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every test works in its own folder and SQLite file, and nothing is posted unless the test sets a webhook."""
    monkeypatch.setenv("IRISH_GRID_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("IRISH_GRID_DB_URL", f"sqlite:///{(tmp_path / 'test.db').as_posix()}")
    monkeypatch.delenv("IRISH_GRID_SOURCE", raising=False)
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)


@pytest.fixture(scope="session")
def all_90_days(tmp_path_factory: pytest.TempPathFactory) -> str:
    """A database with all 90 days loaded."""
    folder = tmp_path_factory.mktemp("all_days")
    url = f"sqlite:///{(folder / 'all_days.db').as_posix()}"
    day, last = dt.date.fromisoformat(FIRST_DAY), dt.date.fromisoformat(LAST_DAY)
    while day <= last:
        run_day(day.isoformat(), folder, url)
        day += dt.timedelta(days=1)
    return url
