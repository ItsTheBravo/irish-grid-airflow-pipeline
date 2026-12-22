"""The alert for a bad day: what it says, that it arrives, and what happens when the webhook is down."""
from __future__ import annotations

import json
import logging
import threading
from http.server import HTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest
from alert_listener import AlertListener

from irish_grid_pipeline.alerts import alert_on_failure
from irish_grid_pipeline.validate import BadDay
from irish_grid_pipeline.warehouse import open_warehouse

FAILED = [{"check": "all_48_half_hours", "reason": "6 of 48 half-hours arrived"}]


def fail(error: Exception, step: str = "check") -> None:
    """Call the alert the way Airflow does when a task is out of retries."""
    task = SimpleNamespace(task_id=step, try_number=2)
    alert_on_failure({"task_instance": task, "ds": "2026-11-14", "run_id": "backfill__2026-11-14", "exception": error})


def logged(tmp_path: Path) -> dict:
    return json.loads((tmp_path / "alerts" / "alerts.jsonl").read_text(encoding="utf-8"))


def test_the_webhook_receives_the_same_alert_that_is_saved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with HTTPServer(("127.0.0.1", 0), AlertListener) as server:
        monkeypatch.setenv("ALERT_WEBHOOK_URL", f"http://127.0.0.1:{server.server_port}")
        threading.Thread(target=server.handle_request, daemon=True).start()
        fail(BadDay("2026-11-14", FAILED))
    received = json.loads(capsys.readouterr().out)

    assert received["text"] == "14 November 2026 was not loaded, because it failed 1 of 9 checks."
    assert received["failed_checks"] == FAILED
    assert received["rerun_command"] == (
        "airflow backfill create --dag-id irish_grid_pipeline --from-date 2026-11-14 --to-date 2026-11-14 --reprocess-behavior failed"
    )
    assert received == logged(tmp_path)
    with open_warehouse() as conn:
        assert [r["alert_id"] for r in conn.rows("SELECT * FROM pipeline_alerts")] == [received["alert_id"]]


@pytest.mark.parametrize(
    ("step", "what"), [("extract", "was not loaded"), ("load", "was not loaded"), ("summarise", "was loaded but not summarised")]
)
def test_the_alert_says_how_far_the_day_got(tmp_path: Path, step: str, what: str) -> None:
    fail(ConnectionError("lost the database"), step)
    assert logged(tmp_path)["text"] == f"14 November 2026 {what}, because the {step} step failed: lost the database."


def test_a_dead_webhook_is_reported_and_the_alert_is_still_saved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://127.0.0.1:9")
    with caplog.at_level(logging.ERROR):
        fail(TimeoutError("the source took too long"))
    assert logged(tmp_path)["text"] == "14 November 2026 was not loaded, because the check step failed: the source took too long."
    assert "The alert for 2026-11-14 did not reach the webhook" in caplog.text
    with open_warehouse() as conn:
        assert len(conn.rows("SELECT * FROM pipeline_alerts")) == 1
