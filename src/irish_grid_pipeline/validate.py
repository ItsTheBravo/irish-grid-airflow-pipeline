"""The nine checks a day must pass before it loads. Each returns what's wrong in plain English, or None if nothing is."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, NamedTuple

from irish_grid_pipeline.config import (
    FUEL_NAMES,
    HALF_HOURS,
    MAX_CO2_G_PER_KWH,
    MAX_DEMAND_MW,
    MAX_FUEL_MW,
    MAX_PUMPING_MW,
    MAX_TEMP_C,
    MAX_TRADE_MW,
    MAX_WIND_KT,
    MIN_DEMAND_MW,
    MIN_READINGS,
    MIN_STATIONS,
    MIN_TEMP_C,
    STATIONS,
    required_fuels,
)


class Day(NamedTuple):
    date: str
    asked_for: str
    grid: list[dict[str, Any]]
    weather: list[dict[str, Any]]


class BadDay(RuntimeError):
    """A day failed at least one check, so it must not load."""

    def __init__(self, day: str, failed: list[dict[str, str]]) -> None:
        self.day = day
        self.failed = failed
        super().__init__(f"{day} failed {len(failed)} of {len(CHECKS)} checks: " + "; ".join(f["reason"] for f in failed))


def _time(row: dict[str, Any]) -> str:
    return f"{str(row.get('interval_start_utc'))[11:16]} UTC"


def _outside(value: float | None, low: float, high: float) -> bool:
    return value is not None and not low <= float(value) <= high


def _describe(problems: list[str], what: str) -> str | None:
    """How many problems there are, and the first one."""
    if len(problems) <= 1:
        return f"1 {what.format(s='')}: {problems[0]}" if problems else None
    return f"{len(problems)} {what.format(s='s')}, first: {problems[0]}"


def all_48_half_hours(day: Day) -> str | None:
    midnight = dt.datetime.fromisoformat(day.date).replace(tzinfo=dt.UTC)
    expected = [(midnight + dt.timedelta(minutes=30 * i)).strftime("%Y-%m-%dT%H:%M:%SZ") for i in range(HALF_HOURS)]
    actual = [str(r.get("interval_start_utc")) for r in day.grid]
    if len(actual) != HALF_HOURS:
        return f"{len(actual)} of {HALF_HOURS} half-hours arrived"
    return None if actual == expected else "the half-hours are repeated, out of order or from another day"


def enough_readings(day: Day) -> str | None:
    demand = sum(r.get("load_mw") is not None for r in day.grid)
    generation = sum(r.get("total_domestic_gen_mw") is not None for r in day.grid)
    if min(demand, generation) >= MIN_READINGS:
        return None
    return f"{demand} half-hours have demand and {generation} have generation, at least {MIN_READINGS} of each needed"


def enough_weather_stations(day: Day) -> str | None:
    stations = {str(w.get("station_id")) for w in day.weather if w.get("mean_wind_kt") is not None}
    if len(stations) >= MIN_STATIONS:
        return None
    return f"{len(stations)} of {len(STATIONS)} weather stations reported wind, at least {MIN_STATIONS} needed"


def demand_in_range(day: Day) -> str | None:
    bad = [f"{r['load_mw']:,.0f} MW, {_time(r)}" for r in day.grid if _outside(r.get("load_mw"), MIN_DEMAND_MW, MAX_DEMAND_MW)]
    return _describe(bad, f"demand reading{{s}} outside {MIN_DEMAND_MW:,.0f} to {MAX_DEMAND_MW:,.0f} MW")


def supply_in_range(day: Day) -> str | None:
    limits = {fuel: (FUEL_NAMES[fuel], 0.0, high) for fuel, high in MAX_FUEL_MW.items()}
    # The source reports the electricity used for pumping, and exports, as negative numbers
    limits["hydro_pumped_cons_mw"] = ("pumping", -MAX_PUMPING_MW, 0.0)
    limits["cross_border_mw"] = ("net imports", -MAX_TRADE_MW, MAX_TRADE_MW)
    bad = []
    for r in day.grid:
        for column, (name, low, high) in limits.items():
            if _outside(r.get(column), low, high):
                bad.append(f"{name} at {r[column]:,.0f} MW, {_time(r)}")
        if r.get("total_domestic_gen_mw") == 0:
            bad.append(f"no generation at all, {_time(r)}")
    return _describe(bad, "impossible supply reading{s}")


def shares_and_carbon_in_range(day: Day) -> str | None:
    limits = {
        "renewable_share_gen_pct": ("renewables at {:,.1f}% of generation", 100.0),
        "renewable_share_load_pct": ("renewables at {:,.1f}% of demand", float("inf")),
        "direct_co2_g_per_kwh": ("carbon at {:,.0f} g per kWh", MAX_CO2_G_PER_KWH),
    }
    bad = []
    for r in day.grid:
        for column, (text, high) in limits.items():
            if _outside(r.get(column), 0.0, high):
                bad.append(f"{text.format(r[column])}, {_time(r)}")
    return _describe(bad, "impossible share or carbon figure{s}")


def weather_in_range(day: Day) -> str | None:
    bad = []
    for w in day.weather:
        low, high = w.get("min_temp_c"), w.get("max_temp_c")
        if _outside(w.get("mean_wind_kt"), 0.0, MAX_WIND_KT):
            bad.append(f"wind of {w['mean_wind_kt']:g} knots at station {w.get('station_id')}")
        if _outside(low, MIN_TEMP_C, MAX_TEMP_C) or _outside(high, MIN_TEMP_C, MAX_TEMP_C):
            bad.append(f"{low} to {high} °C at station {w.get('station_id')}")
        elif low is not None and high is not None and low > high:
            bad.append(f"a low of {low} °C above the high of {high} °C at station {w.get('station_id')}")
    return _describe(bad, "impossible weather reading{s}")


def right_day_and_stations(day: Day) -> str | None:
    problems = []
    if day.date != day.asked_for:
        problems.append(f"asked for {day.asked_for}, got {day.date}")
    if other_days := {str(r.get("obs_date")) for r in [*day.grid, *day.weather]} - {day.date}:
        problems.append(f"rows from {', '.join(sorted(other_days))}")
    ids = [str(w.get("station_id")) for w in day.weather]
    if len(ids) != len(set(ids)):
        problems.append("a weather station appears twice")
    if unknown := set(ids) - {s.station_id for s in STATIONS}:
        problems.append(f"unknown weather station {', '.join(sorted(unknown))}")
    return "; ".join(problems) or None


def every_fuel_reported(day: Day) -> str | None:
    """A half-hour can have no fuel figures at all, which enough_readings limits, but never only some of them."""
    bad = []
    for r in day.grid:
        fuels = required_fuels(str(r.get("interval_start_utc")))
        missing = [f for f in fuels if r.get(f) is None]
        if missing and len(missing) < len(fuels):
            bad.append(f"no {' or '.join(FUEL_NAMES[f] for f in missing)}, {_time(r)}")
    return _describe(bad, "half-hour{s} missing part of the fuel mix")


CHECKS: tuple[Callable[[Day], str | None], ...] = (
    all_48_half_hours,
    enough_readings,
    enough_weather_stations,
    demand_in_range,
    supply_in_range,
    shares_and_carbon_in_range,
    weather_in_range,
    right_day_and_stations,
    every_fuel_reported,
)


def check_day(payload: dict[str, Any], *, asked_for: str | None = None) -> dict[str, Any]:
    """Run every check, so one alert lists everything that's wrong. Raise BadDay if any of them fails."""
    date = str(payload["obs_date"])
    day = Day(date, asked_for or date, payload["grid_rows"], payload["weather_rows"])
    failed = [{"check": check.__name__, "reason": reason} for check in CHECKS if (reason := check(day))]
    if failed:
        raise BadDay(date, failed)
    return {"obs_date": date, "checks_passed": len(CHECKS)}


def check_staged_file(path: str | Path, *, asked_for: str) -> dict[str, Any]:
    """Check a staged file and return its SHA-256, so the load step can refuse anything but the file that passed."""
    raw = Path(path).read_bytes()
    result = check_day(json.loads(raw), asked_for=asked_for)
    return result | {"staged_path": str(path), "sha256": hashlib.sha256(raw).hexdigest()}
