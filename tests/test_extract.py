"""Reading the source files: their odd layout, coal, missing fuels, polite retries, and breaking a day on purpose."""
from __future__ import annotations

import datetime as dt
import gzip
import json
import urllib.error
from email.message import Message
from pathlib import Path
from typing import Any

import pytest
from break_source import main as break_source

from irish_grid_pipeline import extract
from irish_grid_pipeline.config import STATIONS
from irish_grid_pipeline.extract import extract_day, grid_rows_for_day, http_get_text, parse_station_file
from irish_grid_pipeline.validate import BadDay, check_day

# The notes, the header and three days from the top and near the end of Met Éireann's Dublin Airport file
SAMPLE = Path(__file__).parent / "data" / "met_eireann_dly532_sample.csv"


def staged(day: str, folder: Path) -> dict[str, Any]:
    return json.loads(extract_day(day, staging_root=folder).read_text(encoding="utf-8"))


def saved_grid() -> dict[str, Any]:
    return json.loads(gzip.decompress(extract.GRID_FILE.read_bytes()))


def test_the_saved_files_are_unchanged_and_cover_90_days() -> None:
    manifest = extract.verify_saved_files()
    assert manifest["window_days"] == 90
    assert manifest["archives"]["entsoe_ie_grid"]["half_hour_intervals"] == 4320
    assert manifest["archives"]["met_eireann_weather"]["station_day_rows"] == 540


def test_met_eireann_files_open_with_44_lines_of_notes_and_repeat_a_column_name_six_times(tmp_path: Path) -> None:
    lines = SAMPLE.read_text(encoding="utf-8").splitlines()
    assert next(i for i, line in enumerate(lines) if line.startswith("date,")) == 44
    assert lines[44].split(",").count("ind") == 6

    rows = parse_station_file("\n".join(lines), STATIONS[0])
    assert [r["obs_date"] for r in rows] == ["2026-10-23", "2026-10-24", "2026-10-25"]
    saved = next(w for w in staged("2026-10-24", tmp_path)["weather_rows"] if w["station_id"] == "532")
    assert rows[1] == saved


def test_coal_is_missing_in_september_and_a_zero_from_october(tmp_path: Path) -> None:
    raw = saved_grid()
    series = {p["name"]: p["data"] for p in raw["production_types"]}
    reported = [i for i, gas in enumerate(series["Fossil gas"]) if gas is not None]
    blank = [i for i in reported if series["Fossil hard coal"][i] is None]
    # One unbroken stretch. Coal starts at midnight Irish time on 1 October, which is 23:00 UTC the evening before
    assert blank == reported[: len(blank)]
    first_reported = dt.datetime.fromtimestamp(raw["unix_seconds"][reported[len(blank)]], dt.UTC)
    assert first_reported == dt.datetime(2026, 9, 30, 23, tzinfo=dt.UTC)
    assert series["Fossil hard coal"][reported[len(blank)]] == 0

    september = staged("2026-09-10", tmp_path)["grid_rows"][20]
    assert september["fossil_hard_coal_mw"] == 0.0 and september["total_domestic_gen_mw"] is not None


def test_coal_must_report_from_midnight_on_1_october_in_ireland(tmp_path: Path) -> None:
    """30 September has no coal figures until 23:00 UTC and loads. A gap from then on stops the day."""
    assert check_day(staged("2026-09-30", tmp_path))["checks_passed"] == 9
    for start, day in (("2026-09-30T23:00", "2026-09-30"), ("2026-10-01T00:00", "2026-10-01")):
        raw = saved_grid()
        coal = next(p["data"] for p in raw["production_types"] if p["name"] == "Fossil hard coal")
        first = raw["unix_seconds"].index(int(dt.datetime.fromisoformat(start + "+00:00").timestamp()))
        coal[first:] = [None] * len(coal[first:])
        payload = staged(day, tmp_path) | {"grid_rows": grid_rows_for_day(raw, day)}
        with pytest.raises(BadDay, match=f"first: no coal, {start[-5:]} UTC"):
            check_day(payload)


@pytest.mark.parametrize("name", ["Fossil oil", "Fossil peat", "Fossil hard coal", "Hydro Run-of-River", "Others"])
def test_a_missing_fuel_never_counts_as_zero(name: str, tmp_path: Path) -> None:
    raw = saved_grid()
    raw["production_types"] = [p for p in raw["production_types"] if p["name"] != name]
    day = staged("2026-11-07", tmp_path)
    day["grid_rows"] = grid_rows_for_day(raw, "2026-11-07")
    assert all(r["total_domestic_gen_mw"] is None and r["direct_co2_g_per_kwh"] is None for r in day["grid_rows"])
    with pytest.raises(BadDay, match="missing part of the fuel mix"):
        check_day(day)


def test_a_day_can_be_broken_on_purpose_and_fixed_again(tmp_path: Path) -> None:
    break_source(["--incomplete", "2026-11-14", "--wrong", "2026-11-15"])
    for day, reasons in {
        "2026-11-14": ["6 of 48 half-hours arrived", "6 half-hours have demand and 6 have generation, at least 30 of each needed"],
        "2026-11-15": ["1 impossible supply reading: wind at -145 MW, 12:00 UTC"],
    }.items():
        with pytest.raises(BadDay) as bad:
            check_day(staged(day, tmp_path))
        assert [f["reason"] for f in bad.value.failed] == reasons
    assert check_day(staged("2026-11-16", tmp_path))["checks_passed"] == 9

    break_source(["--fix"])
    assert check_day(staged("2026-11-14", tmp_path))["checks_passed"] == 9
    assert check_day(staged("2026-11-15", tmp_path))["checks_passed"] == 9


def test_a_retry_waits_as_long_as_the_server_asks(monkeypatch: pytest.MonkeyPatch) -> None:
    headers = Message()
    headers["Retry-After"] = "30"
    replies: list[Any] = [urllib.error.HTTPError("https://example.com", 429, "slow down", headers, None), b"ok"]
    waits: list[float] = []

    class Reply:
        def __init__(self, body: bytes) -> None:
            self.body = body

        def __enter__(self) -> Reply:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def read(self) -> bytes:
            return self.body

    def urlopen(*_: object, **__: object) -> Reply:
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return Reply(reply)

    monkeypatch.setattr(extract.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(extract.time, "sleep", waits.append)
    assert http_get_text("https://example.com") == "ok"
    assert waits == [30.0]
