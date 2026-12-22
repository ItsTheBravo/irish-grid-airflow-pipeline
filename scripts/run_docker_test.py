"""The failure test, on the real Docker stack: break two of the 90 days, check the alerts, repair them, rerun a healthy day.

It needs a clean start, because a backfill skips days that have already run, and two tools for looking at the results:

    docker compose down -v
    docker compose up -d --wait
    pip install "psycopg[binary]" playwright
    playwright install chromium
    python scripts/run_docker_test.py
"""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from irish_grid_pipeline import DAG_ID  # noqa: E402
from irish_grid_pipeline.config import FIRST_DAY, LAST_DAY  # noqa: E402

WAREHOUSE = "postgresql://airflow:local@localhost:5432/irish_grid_dw"
AIRFLOW_DB = "postgresql://airflow:local@localhost:5432/airflow"
AIRFLOW_URL = "http://localhost:8080"
INCOMPLETE_DAY, WRONG_DAY, HEALTHY_DAY = "2026-11-14", "2026-11-15", "2026-10-24"
BAD_DAYS = [INCOMPLETE_DAY, WRONG_DAY]
EVERY_DAY = [str(dt.date.fromisoformat(FIRST_DAY) + dt.timedelta(days=n)) for n in range(90)]

# What each alert must say
EXPECTED_FAILURES = {
    INCOMPLETE_DAY: [
        {"check": "all_48_half_hours", "reason": "6 of 48 half-hours arrived"},
        {"check": "enough_readings", "reason": "6 half-hours have demand and 6 have generation, at least 30 of each needed"},
    ],
    WRONG_DAY: [{"check": "supply_in_range", "reason": "1 impossible supply reading: wind at -145 MW, 12:00 UTC"}],
}

# How every try of every step should end, in order
OK, FAILED = "success", "failed"
RAN_ONCE = {"extract": [OK], "check": [OK], "load": [OK], "summarise": [OK]}
STOPPED = {"extract": [OK], "check": [FAILED, FAILED]}
REPAIRED = {"extract": [OK, OK], "check": [FAILED, FAILED, OK], "load": [OK], "summarise": [OK]}
RAN_TWICE = {"extract": [OK, OK], "check": [OK, OK], "load": [OK, OK], "summarise": [OK, OK]}
Tries = dict[str, dict[str, list[str]]]


def in_airflow(*command: str) -> str:
    """Run a command inside the scheduler's container."""
    print("$", *command, flush=True)
    done = subprocess.run(
        ["docker", "compose", "exec", "-T", "airflow-scheduler", *command], cwd=ROOT, text=True, capture_output=True
    )
    if done.returncode:
        raise RuntimeError(f"{' '.join(command)} failed:\n{done.stdout[-3000:]}\n{done.stderr[-3000:]}")
    return done.stdout


def query(database: str, sql: str, *params: Any) -> list[dict[str, Any]]:
    with psycopg.connect(database, row_factory=dict_row) as conn:
        return conn.execute(sql, params).fetchall()


def run_backfill(command: list[str], *, timeout_minutes: int = 15) -> float:
    """Start a backfill, wait until Airflow marks it complete, and return its time in seconds by Airflow's own clock: from
    when the backfill was created to when its last run ended. The wait here is longer, because marking it can take 30 seconds."""
    in_airflow(*command)
    backfill = query(AIRFLOW_DB, "SELECT id FROM backfill ORDER BY id DESC LIMIT 1")[0]["id"]
    deadline = time.monotonic() + timeout_minutes * 60
    while query(AIRFLOW_DB, "SELECT completed_at FROM backfill WHERE id = %s", backfill)[0]["completed_at"] is None:
        if time.monotonic() > deadline:
            raise TimeoutError(f"Backfill {backfill} didn't finish in {timeout_minutes} minutes: {run_states()}")
        time.sleep(3)
    took = query(
        AIRFLOW_DB,
        """
        SELECT EXTRACT(EPOCH FROM MAX(r.end_date) - MIN(b.created_at)) AS seconds
        FROM backfill b JOIN dag_run r ON r.backfill_id = b.id
        WHERE b.id = %s
        """,
        backfill,
    )[0]["seconds"]
    print(f"Backfill {backfill} finished in {took:.1f}s: {run_states()}", flush=True)
    return round(float(took), 1)


def run_states() -> dict[str, int]:
    rows = query(AIRFLOW_DB, "SELECT state, COUNT(*) AS runs FROM dag_run WHERE dag_id = %s GROUP BY state", DAG_ID)
    return {r["state"]: r["runs"] for r in rows}


def tries_so_far() -> Tries:
    """How every try of every task ended, by day, from Airflow's history. Airflow 3.4 keeps a row for each try."""
    days: Tries = {}
    for row in query(
        AIRFLOW_DB,
        """
        SELECT to_char(r.logical_date AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day, t.task_id AS task, t.try_number, t.state
        FROM task_instance t JOIN dag_run r ON r.dag_id = t.dag_id AND r.run_id = t.run_id
        WHERE t.dag_id = %s AND t.state IN ('success', 'failed')
        ORDER BY day, task, t.try_number
        """,
        DAG_ID,
    ):
        tries = days.setdefault(row["day"], {}).setdefault(row["task"], [])
        assert row["try_number"] == len(tries) + 1, f"{row['day']} {row['task']} jumped to try {row['try_number']}"
        tries.append(row["state"])
    return days


def check_tries(special: Tries) -> Tries:
    """Every day must have run once and passed, except the ones named. Airflow 2 sometimes counted a task twice before it ran,
    which used up its retry, so a lost, repeated or extra try fails the test."""
    expected, actual = dict.fromkeys(EVERY_DAY, RAN_ONCE) | special, tries_so_far()
    wrong = {day: actual.get(day) for day in expected if actual.get(day) != expected[day]}
    assert not wrong and actual.keys() == expected.keys(), f"Unexpected tries: {wrong}"
    return actual


def how_many(tries: Tries) -> int:
    return sum(len(results) for steps in tries.values() for results in steps.values())


def alerts_received() -> list[dict[str, Any]]:
    """What the listener printed, one alert per line."""
    done = subprocess.run(
        ["docker", "compose", "logs", "--no-log-prefix", "--no-color", "alert-listener"],
        cwd=ROOT,
        text=True,
        encoding="utf-8",
        capture_output=True,
        check=True,
    )
    alerts = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
    return sorted(alerts, key=lambda a: a["day"])


def check_alerts() -> list[dict[str, Any]]:
    """Both bad days' alerts must reach the listener with the right contents, and match the database and the log file."""
    alerts = alerts_received()
    assert [a["day"] for a in alerts] == BAD_DAYS, f"The listener received alerts for {[a['day'] for a in alerts]}"
    for alert in alerts:
        day, failed = alert["day"], EXPECTED_FAILURES[alert["day"]]
        assert alert["failed_checks"] == failed, f"Wrong failures in the alert for {day}: {alert['failed_checks']}"
        assert alert["text"] == f"{int(day[-2:])} November 2026 was not loaded, because it failed {len(failed)} of 9 checks."
        assert (alert["step"], alert["try_number"]) == ("check", 2), f"Unexpected step or try for {day}: {alert}"
        assert alert["rerun_command"].split() == backfill_command(day, day, "failed"), f"Wrong command for {day}: {alert}"
    ids = {a["alert_id"] for a in alerts}
    log_file = (ROOT / "data" / "alerts" / "alerts.jsonl").read_text(encoding="utf-8").splitlines()
    assert ids <= {json.loads(line)["alert_id"] for line in log_file}, "An alert is missing from the log file"
    in_database = {r["alert_id"] for r in query(WAREHOUSE, "SELECT alert_id FROM pipeline_alerts")}
    assert in_database == ids, "The database holds different alerts"
    return alerts


def rows_for(day: str) -> dict[str, list[dict[str, Any]]]:
    """Everything the warehouse holds for a day, without the times it was written."""
    tables = {
        "grid_half_hourly_observations": "interval_start_utc",
        "weather_station_daily": "station_id",
        "daily_grid_weather_summary": "obs_date",
    }
    written = ("loaded_at_utc", "summarized_at_utc")
    return {
        table: [
            {k: v for k, v in row.items() if k not in written}
            for row in query(WAREHOUSE, f"SELECT * FROM {table} WHERE obs_date = %s ORDER BY {key}", day)
        ]
        for table, key in tables.items()
    }


def check_rerun_changes_nothing() -> dict[str, Any]:
    """Damage a healthy day in the warehouse, rerun it, and prove every row comes back the same, apart from when it was written."""
    before, written = rows_for(HEALTHY_DAY), first_written(HEALTHY_DAY)
    with psycopg.connect(WAREHOUSE) as conn:
        conn.execute(
            "UPDATE grid_half_hourly_observations SET load_mw = load_mw + 1000 WHERE interval_start_utc = %s",
            (f"{HEALTHY_DAY}T12:00:00Z",),
        )
        conn.execute(
            "INSERT INTO grid_half_hourly_observations (interval_start_utc, obs_date, loaded_at_utc) VALUES (%s, %s, 'stray')",
            (f"{HEALTHY_DAY}T12:15:00Z", HEALTHY_DAY),
        )
    assert rows_for(HEALTHY_DAY) != before, "The damage didn't take, so this test would prove nothing"
    seconds = run_backfill(backfill_command(HEALTHY_DAY, HEALTHY_DAY, "completed"))
    after = rows_for(HEALTHY_DAY)
    assert [len(rows) for rows in after.values()] == [len(rows) for rows in before.values()], f"{HEALTHY_DAY} gained or lost rows"
    different = sum(a != b for table in before for a, b in zip(before[table], after[table], strict=True))
    assert different == 0, f"{different} rows of {HEALTHY_DAY} changed when it was rerun"
    assert first_written(HEALTHY_DAY) > written, f"{HEALTHY_DAY} wasn't written again, so this test proves nothing"
    loads = query(WAREHOUSE, "SELECT COUNT(*) AS n FROM pipeline_audit_log WHERE obs_date = %s", HEALTHY_DAY)[0]["n"]
    assert loads == 2, f"Expected {HEALTHY_DAY} to have loaded twice, not {loads} times"
    return {
        "day": HEALTHY_DAY,
        "rows_compared": sum(map(len, after.values())),
        "rows_different_apart_from_when_they_were_written": different,
        "seconds": seconds,
    }


def first_written(day: str) -> str:
    return query(WAREHOUSE, "SELECT MIN(loaded_at_utc) AS t FROM grid_half_hourly_observations WHERE obs_date = %s", day)[0]["t"]


def backfill_command(start: str, end: str, reprocess: str = "none") -> list[str]:
    dates = ["--from-date", start, "--to-date", end]
    return ["airflow", "backfill", "create", "--dag-id", DAG_ID, *dates, "--reprocess-behavior", reprocess]


def loaded_days() -> set[str]:
    return {r["obs_date"] for r in query(WAREHOUSE, "SELECT obs_date FROM daily_grid_weather_summary")}


def take_screenshot(name: str) -> None:
    """Airflow's own page for the pipeline, with one column for each of the 90 days."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page(viewport={"width": 1940, "height": 384})
        page.goto(f"{AIRFLOW_URL}/dags/{DAG_ID}?limit=90", wait_until="domcontentloaded", timeout=60_000)
        page.get_by_label("Collapse Details Panel").first.click(timeout=60_000)
        page.mouse.move(700, 100)
        page.wait_for_timeout(6_000)
        days = page.eval_on_selector_all("[data-run-id]", "columns => new Set(columns.map(c => c.dataset.runId)).size")
        assert days == 90, f"The page shows {days} days, not 90"
        page.screenshot(path=ROOT / "docs" / "img" / name)
        browser.close()


def main() -> None:
    assert not run_states(), "Start clean first: docker compose down -v, then docker compose up -d --wait"

    # 1. Break two days, then load all 90
    in_airflow("python", "scripts/break_source.py", "--incomplete", INCOMPLETE_DAY, "--wrong", WRONG_DAY)
    first_pass = run_backfill([*backfill_command(FIRST_DAY, LAST_DAY), "--max-active-runs", "8"])
    assert run_states() == {"success": 88, "failed": 2}, f"Expected 88 good days and 2 bad ones, got {run_states()}"
    healthy = loaded_days()
    assert len(healthy) == 88 and not healthy & set(BAD_DAYS), "A bad day reached the warehouse"
    tries = check_tries(dict.fromkeys(BAD_DAYS, STOPPED))
    counted = {"after_the_90_day_load": how_many(tries)}
    alerts = check_alerts()
    take_screenshot("airflow_caught_failure.png")

    # 2. Fix the source. Repair one day with the command from its alert, and the rest with one command for all 90 days
    in_airflow("python", "scripts/break_source.py", "--fix")
    repairs, special = [], dict.fromkeys(BAD_DAYS, STOPPED)
    for command, day in (
        (alerts[0]["rerun_command"].split(), INCOMPLETE_DAY),
        (backfill_command(FIRST_DAY, LAST_DAY, "failed"), WRONG_DAY),
    ):
        seconds, before = run_backfill(command), tries
        tries = check_tries(special := special | {day: REPAIRED})
        ran_again = [d for d in EVERY_DAY if tries[d] != before[d]]
        assert ran_again == [day], f"Expected only {day} to run again, got {ran_again}"
        repairs.append({"command": " ".join(command), "days_that_ran_again": ran_again, "seconds": seconds})
    counted["after_the_repairs"] = how_many(tries)
    assert run_states() == {"success": 90}, f"Expected 90 good days, got {run_states()}"
    assert len(loaded_days()) == 90
    take_screenshot("airflow_green_backfill.png")

    # 3. Rerun a healthy day
    rerun = check_rerun_changes_nothing()
    tries = check_tries(special | {HEALTHY_DAY: RAN_TWICE})
    counted["after_the_healthy_day_was_rerun"] = how_many(tries)
    failed = [f"{day} {step} try {n}" for day in EVERY_DAY for step, ends in tries[day].items() for n, end in enumerate(ends, 1) if end == FAILED]
    mismatches = query(AIRFLOW_DB, "SELECT COUNT(*) AS n FROM log WHERE event = 'state mismatch'")[0]["n"]

    counts = query(
        WAREHOUSE,
        """
        SELECT (SELECT COUNT(*) FROM grid_half_hourly_observations) AS half_hours,
               (SELECT COUNT(*) FROM weather_station_daily) AS station_days,
               (SELECT COUNT(*) FROM daily_grid_weather_summary) AS days
        """,
    )[0]
    assert counts == {"half_hours": 4320, "station_days": 540, "days": 90}, counts
    report = {
        "finished_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "github_run_id": os.environ.get("GITHUB_RUN_ID", "local"),
        "airflow_version": in_airflow("airflow", "version").strip().splitlines()[-1],
        "cpus": os.cpu_count(),
        "days_loaded_with_two_broken": len(healthy),
        "days_stopped": BAD_DAYS,
        "backfill_seconds": first_pass,
        "repairs": repairs,
        "healthy_day_rerun": rerun,
        "tries": counted | {"that_failed": failed, "airflow_state_mismatch_events": mismatches},
        "warehouse_rows": counts,
        "alerts_received_by_webhook": alerts,
    }
    path = ROOT / "artifacts" / "docker_test.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
