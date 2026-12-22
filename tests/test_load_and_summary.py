"""Loading and summarising: a rerun replaces the day, a crash loses nothing, and the daily figures are right."""
from __future__ import annotations

import csv
import datetime as dt
import gzip
import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import pytest
from conftest import run_day

from irish_grid_pipeline.extract import GRID_FILE, WEATHER_FILE, extract_day
from irish_grid_pipeline.validate import check_staged_file
from irish_grid_pipeline.warehouse import Connection, load_day, open_warehouse

DAY = "2026-10-24"
TABLES = ("grid_half_hourly_observations", "weather_station_daily", "daily_grid_weather_summary")


def everything(url: str | None = None) -> dict[str, list[dict[str, Any]]]:
    """All rows, without the times they were written."""
    with open_warehouse(url) as conn:
        return {
            table: [
                {k: v for k, v in row.items() if k not in ("loaded_at_utc", "summarized_at_utc")}
                for row in conn.rows(f"SELECT * FROM {table} ORDER BY 1, 2")
            ]
            for table in TABLES
        }


def test_a_rerun_puts_a_damaged_day_back_as_it_was(tmp_path: Path) -> None:
    run_day(DAY, tmp_path)
    before = everything()
    assert [len(rows) for rows in before.values()] == [48, 6, 1]
    with open_warehouse() as conn:
        conn.execute("UPDATE grid_half_hourly_observations SET load_mw = 1 WHERE interval_start_utc = ?", [f"{DAY}T12:00:00Z"])
        stray = {"interval_start_utc": f"{DAY}T12:15:00Z", "obs_date": DAY, "loaded_at_utc": "stray"}
        conn.insert("grid_half_hourly_observations", [stray])
    assert everything() != before
    run_day(DAY, tmp_path)
    assert everything() == before


def test_missing_trade_figures_are_counted_and_never_become_zero_imports(tmp_path: Path) -> None:
    def no_trade(day: dict[str, Any]) -> None:
        for row in day["grid_rows"]:
            row["cross_border_mw"] = None

    run_day(DAY, tmp_path)
    saved = everything()["daily_grid_weather_summary"][0]
    assert saved["populated_trade_slots"] == 28 and saved["net_imports_mwh"] is not None
    run_day(DAY, tmp_path, change=no_trade)
    without = everything()["daily_grid_weather_summary"][0]
    assert without == saved | {"populated_trade_slots": 0, "net_imports_mwh": None}


def test_a_crash_halfway_through_a_load_changes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    run_day(DAY, tmp_path)
    before = everything()
    staged = extract_day(DAY, staging_root=tmp_path)
    sha256 = check_staged_file(staged, asked_for=DAY)["sha256"]
    insert = Connection.insert

    def crash_on_weather(self: Connection, table: str, rows: Any) -> None:
        if table == "weather_station_daily":
            raise ConnectionError("lost the database")
        insert(self, table, rows)

    monkeypatch.setattr(Connection, "insert", crash_on_weather)
    with pytest.raises(ConnectionError):
        load_day(staged, asked_for=DAY, sha256=sha256)
    assert everything() == before


def test_the_load_step_refuses_a_changed_file_or_another_day(tmp_path: Path) -> None:
    staged = extract_day(DAY, staging_root=tmp_path)
    sha256 = check_staged_file(staged, asked_for=DAY)["sha256"]
    with pytest.raises(ValueError, match="the file holds"):
        load_day(staged, asked_for="2026-10-25", sha256=sha256)
    staged.write_text(staged.read_text(encoding="utf-8") + " ", encoding="utf-8")
    with pytest.raises(ValueError, match="changed after it was checked"):
        load_day(staged, asked_for=DAY, sha256=sha256)


def expected_summaries() -> dict[str, dict[str, Any]]:
    """Every daily figure again, straight from the saved source files, sharing no code with the pipeline."""
    grams = {"Fossil gas": 400, "Fossil oil": 730, "Fossil hard coal": 920, "Fossil peat": 1060, "Others": 450}
    grams |= {"Wind onshore": 0, "Hydro Run-of-River": 0, "Hydro pumped storage": 0}
    raw = json.loads(gzip.decompress(GRID_FILE.read_bytes()))
    series = {p["name"]: p["data"] for p in raw["production_types"]}
    slots = defaultdict(list)
    for i, epoch in enumerate(raw["unix_seconds"]):
        time = dt.datetime.fromtimestamp(epoch, dt.UTC)
        slots[time.date().isoformat()].append({"time": time} | {name: values[i] for name, values in series.items()})
    stations = defaultdict(list)
    for row in csv.DictReader(gzip.open(WEATHER_FILE, "rt", encoding="utf-8")):
        stations[row["obs_date"]].append(row)

    def mean(rows: list[dict[str, str]], column: str) -> float:
        values = [float(r[column]) for r in rows if r[column]]
        return sum(values) / len(values)

    out = {}
    for day, rows in slots.items():
        demand = [r for r in rows if r["Load"] is not None]
        fuels = [{f: r[f] or 0 for f in grams} for r in rows if r["Fossil gas"] is not None]
        energy = {f: sum(r[f] for r in fuels) / 2 for f in grams}
        total, co2 = sum(energy.values()), sum(energy[f] * grams[f] for f in grams) / 1000
        both = [r for r in demand if r["Wind onshore"] is not None]
        peak = max(r["Load"] for r in demand)
        weather = stations[day]
        out[day] = {
            "obs_date": day,
            "populated_load_slots": len(demand),
            "populated_gen_slots": len(fuels),
            "populated_trade_slots": sum(r["Cross border electricity trading"] is not None for r in rows),
            "weather_stations_count": len(weather),
            "total_demand_mwh": sum(r["Load"] for r in demand) / 2,
            "mean_demand_mw": sum(r["Load"] for r in demand) / len(demand),
            "peak_demand_mw": peak,
            "peak_demand_utc": max(r["time"] for r in demand if r["Load"] == peak).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "total_domestic_gen_mwh": total,
            "wind_onshore_mwh": energy["Wind onshore"],
            "hydro_ror_mwh": energy["Hydro Run-of-River"],
            "fossil_gas_mwh": energy["Fossil gas"],
            "fossil_oil_peat_coal_mwh": energy["Fossil oil"] + energy["Fossil peat"] + energy["Fossil hard coal"],
            "net_imports_mwh": sum(r["Cross border electricity trading"] or 0 for r in rows) / 2,
            "wind_share_of_gen_pct": 100 * energy["Wind onshore"] / total,
            "wind_share_of_demand_pct": 100 * sum(r["Wind onshore"] for r in both) / sum(r["Load"] for r in both),
            "renewable_share_of_gen_pct": 100 * (energy["Wind onshore"] + energy["Hydro Run-of-River"]) / total,
            "direct_co2_tonnes": co2,
            "direct_co2_g_per_kwh": 1000 * co2 / total,
            "national_mean_wind_kt": mean(weather, "mean_wind_kt"),
            "national_mean_wind_mps": mean(weather, "mean_wind_kt") * 0.514444,
            "atlantic_mean_wind_kt": mean([w for w in weather if w["station_id"] in ("518", "2275", "2375", "1575")], "mean_wind_kt"),
            "max_station_gust_kt": max(float(w["max_gust_kt"]) for w in weather if w["max_gust_kt"]),
            "national_mean_temp_c": mean(weather, "mean_temp_c"),
            "national_hdd_15_5c": mean(weather, "hdd_15_5c"),
        }
    return out


def test_every_figure_in_all_90_daily_summaries_is_right(all_90_days: str) -> None:
    summaries = everything(all_90_days)["daily_grid_weather_summary"]
    expected = expected_summaries()
    assert [s["obs_date"] for s in summaries] == sorted(expected) and len(summaries) == 90
    for summary in summaries:
        # The pipeline rounds to two decimals
        assert summary == pytest.approx(expected[summary["obs_date"]], abs=0.0051), summary["obs_date"]
