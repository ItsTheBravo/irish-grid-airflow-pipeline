"""One alert for each day that fails: kept in a log file and the database, and posted to a webhook if one is set."""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import urllib.request
import uuid
from typing import Any

from irish_grid_pipeline import DAG_ID
from irish_grid_pipeline.config import data_dir
from irish_grid_pipeline.validate import CHECKS, BadDay
from irish_grid_pipeline.warehouse import save_alert, utc_now

log = logging.getLogger(__name__)


def build_alert(*, day: str, step: str, run_id: str, try_number: int, error: BaseException | str) -> dict[str, Any]:
    """Why the day failed, in plain English, and the command that reruns it once the source is fixed."""
    date = dt.date.fromisoformat(day)
    failed = error.failed if isinstance(error, BadDay) else []
    why = f"it failed {len(failed)} of {len(CHECKS)} checks" if failed else f"the {step} step failed: {error}"
    # The summary runs after the load, so by then the day's rows are already in the database
    what = "was loaded but not summarised" if step == "summarise" else "was not loaded"
    return {
        "text": f"{date.day} {date:%B %Y} {what}, because {why}.",
        "day": day,
        "failed_checks": failed,
        "rerun_command": f"airflow backfill create --dag-id {DAG_ID} --from-date {day} --to-date {day} --reprocess-behavior failed",
        "step": step,
        "try_number": try_number,
        "run_id": run_id,
        "sent_at_utc": utc_now(),
        "alert_id": str(uuid.uuid4()),
    }


def _write_to_log_file(alert: dict[str, Any]) -> None:
    path = data_dir() / "alerts" / "alerts.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(alert, ensure_ascii=False) + "\n")


def _post_to_webhook(alert: dict[str, Any]) -> None:
    url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if url:
        body = json.dumps(alert, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json; charset=utf-8"})
        urllib.request.urlopen(request, timeout=8).close()


def send_alert(alert: dict[str, Any]) -> None:
    """Send the alert everywhere it goes. If one place can't be reached, say so in the task's log and carry on with the rest."""
    log.error("%s", alert["text"])
    for place, send in (("log file", _write_to_log_file), ("database", save_alert), ("webhook", _post_to_webhook)):
        try:
            send(alert)
        except Exception:
            log.exception("The alert for %s did not reach the %s", alert["day"], place)


def alert_on_failure(context: dict[str, Any]) -> None:
    """Airflow calls this when a task has failed and has no retries left."""
    ti = context["task_instance"]
    send_alert(
        build_alert(
            day=str(context["ds"]),
            step=ti.task_id,
            run_id=str(context["run_id"]),
            try_number=ti.try_number,
            error=context.get("exception") or "no reason given",
        )
    )
