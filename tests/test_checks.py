"""A bad-data test for every one of the nine checks. Each fault must be caught by its own check and by no other."""
from __future__ import annotations

import copy
import datetime as dt
import gzip
import json
from collections.abc import Callable
from typing import Any

import pytest

from irish_grid_pipeline.config import CO2_G_PER_KWH, FUEL_NAMES, MAX_FUEL_MW
from irish_grid_pipeline.extract import GRID_FILE, extract_day, grid_rows_for_day
from irish_grid_pipeline.validate import CHECKS, BadDay, check_day

DAY = "2026-11-07"
Payload = dict[str, Any]


@pytest.fixture(scope="module")
def saved_day(tmp_path_factory: pytest.TempPathFactory) -> Payload:
    return json.loads(extract_day(DAY, staging_root=tmp_path_factory.mktemp("saved")).read_text(encoding="utf-8"))


@pytest.fixture
def day(saved_day: Payload) -> Payload:
    return copy.deepcopy(saved_day)


def grid(column: str, value: float | None, rows: slice = slice(20, 21)) -> Callable[[Payload], None]:
    """A fault that sets one column in some half-hours. By default, one half-hour."""

    def fault(day: Payload) -> None:
        for row in day["grid_rows"][rows]:
            row[column] = value

    return fault


def weather(column: str, value: Any, rows: slice = slice(0, 1)) -> Callable[[Payload], None]:
    def fault(day: Payload) -> None:
        for row in day["weather_rows"][rows]:
            row[column] = value

    return fault


def one_half_hour_missing(day: Payload) -> None:
    del day["grid_rows"][20]


def two_half_hours_swapped(day: Payload) -> None:
    rows = day["grid_rows"]
    rows[20], rows[21] = rows[21], rows[20]


def no_fuel_figures_for_19_half_hours(day: Payload) -> None:
    for row in day["grid_rows"][:19]:
        row |= dict.fromkeys([*CO2_G_PER_KWH, "total_domestic_gen_mw", "direct_co2_g_per_kwh"])


def source_multiplies(factors: dict[str, float]) -> Callable[[Payload], None]:
    """A fault in the source itself: some of the noon readings are multiplied, and the totals are worked out from those."""

    def fault(day: Payload) -> None:
        raw = json.loads(gzip.decompress(GRID_FILE.read_bytes()))
        noon = raw["unix_seconds"].index(int(dt.datetime(2026, 11, 7, 12, tzinfo=dt.UTC).timestamp()))
        for series in raw["production_types"]:
            series["data"][noon] *= factors.get(series["name"], 1)
        day["grid_rows"] = grid_rows_for_day(raw, DAY)

    return fault


def nothing_generated(rows: slice) -> Callable[[Payload], None]:
    def fault(day: Payload) -> None:
        for row in day["grid_rows"][rows]:
            row |= dict.fromkeys([*CO2_G_PER_KWH, "total_domestic_gen_mw"], 0.0) | {"direct_co2_g_per_kwh": None}

    return fault


EVERY_FUEL_BUT_PEAT = ("Fossil gas", "Fossil oil", "Others", "Wind onshore", "Hydro Run-of-River")


def temperatures_crossed(day: Payload) -> None:
    day["weather_rows"][0] |= {"min_temp_c": 12.0, "max_temp_c": 4.0}


def station_listed_twice(day: Payload) -> None:
    day["weather_rows"].append(dict(day["weather_rows"][0]))


FAULTS: dict[str, dict[str, Callable[[Payload], None]]] = {
    "all_48_half_hours": {
        "one half-hour missing": one_half_hour_missing,
        "two half-hours swapped": two_half_hours_swapped,
    },
    "enough_readings": {
        "no demand for 19 half-hours": grid("load_mw", None, slice(0, 19)),
        "no fuel figures for 19 half-hours": no_fuel_figures_for_19_half_hours,
    },
    "enough_weather_stations": {"two stations with no wind speed": weather("mean_wind_kt", None, slice(0, 2))},
    "demand_in_range": {"demand too low": grid("load_mw", 1499.0), "demand too high": grid("load_mw", 8001.0)},
    "supply_in_range": {
        "gas ten times too high": source_multiplies({"Fossil gas": 10}),
        "oil ten times too high": source_multiplies({"Fossil oil": 10}),
        **{f"{FUEL_NAMES[fuel]} over its limit": grid(fuel, limit + 1) for fuel, limit in MAX_FUEL_MW.items()},
        "wind below zero": grid("wind_onshore_mw", -145.0),
        "gas below zero": grid("fossil_gas_mw", -1.0),
        "nothing generated all day": nothing_generated(slice(None)),
        "nothing generated in one half-hour": nothing_generated(slice(20, 21)),
        "pumping with the wrong sign": grid("hydro_pumped_cons_mw", 50.0),
        "too much pumping": grid("hydro_pumped_cons_mw", -401.0),
        "too many imports": grid("cross_border_mw", 2001.0),
        "too many exports": grid("cross_border_mw", -2001.0),
    },
    "shares_and_carbon_in_range": {
        "renewables over 100% of generation": grid("renewable_share_gen_pct", 100.1),
        "renewables below zero": grid("renewable_share_load_pct", -0.1),
        "carbon too high, because every fuel but peat reads zero": source_multiplies(dict.fromkeys(EVERY_FUEL_BUT_PEAT, 0)),
    },
    "weather_in_range": {
        "wind of 101 knots": weather("mean_wind_kt", 101.0),
        "41 degrees": weather("max_temp_c", 41.0),
        "low above high": temperatures_crossed,
    },
    "right_day_and_stations": {
        "a row from another day": weather("obs_date", "2026-11-06"),
        "an unknown station": weather("station_id", "9999"),
        "a station twice": station_listed_twice,
    },
    "every_fuel_reported": {
        "no oil for one half-hour": grid("fossil_oil_mw", None),
        "no coal for one half-hour in November": grid("fossil_hard_coal_mw", None),
    },
}


@pytest.mark.parametrize(
    ("check", "fault"),
    [pytest.param(check, fault, id=f"{check}: {name}") for check, faults in FAULTS.items() for name, fault in faults.items()],
)
def test_each_fault_is_caught_by_its_own_check(day: Payload, check: str, fault: Callable[[Payload], None]) -> None:
    assert check_day(day)["checks_passed"] == 9
    fault(day)
    with pytest.raises(BadDay) as bad:
        check_day(day)
    assert [f["check"] for f in bad.value.failed] == [check]


def test_no_check_is_left_untested() -> None:
    assert [check.__name__ for check in CHECKS] == list(FAULTS)


def test_a_day_that_is_only_just_good_enough_passes(day: Payload) -> None:
    for row in day["grid_rows"][:18]:
        row["load_mw"] = None
    day["weather_rows"][0]["mean_wind_kt"] = None
    assert check_day(day)["checks_passed"] == 9


def test_the_wrong_day_is_rejected(day: Payload) -> None:
    with pytest.raises(BadDay, match="asked for 2026-11-08, got 2026-11-07"):
        check_day(day, asked_for="2026-11-08")
