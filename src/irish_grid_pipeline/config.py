"""Settings: dates, sources, assumed carbon factors, and the limits each day is checked against."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
ARCHIVE_DIR = REPO_ROOT / "data" / "archive"
ARTIFACTS_DIR = REPO_ROOT / "artifacts"

FIRST_DAY = "2026-09-02"
LAST_DAY = "2026-11-30"

ENERGY_CHARTS_URL = "https://api.energy-charts.info/public_power"
MET_EIREANN_URL = "https://clidata.met.ie/cli/climate_data/webdata"

DATA_LICENCE = "Creative Commons Attribution 4.0 International (CC BY 4.0)"
KNOTS_TO_MPS = 0.514444
HEATING_BASE_C = 15.5


@dataclass(frozen=True)
class Station:
    station_id: str
    name: str
    zone: str
    is_atlantic: bool


# Six Met Éireann stations. The four on or near the Atlantic coast decide which days count as windy or calm.
STATIONS: tuple[Station, ...] = (
    Station("532", "Dublin Airport", "EAST_COAST", False),
    Station("3904", "Cork Airport", "SOUTH_COAST", False),
    Station("518", "Shannon Airport", "SHANNON_ESTUARY", True),
    Station("2275", "Valentia Observatory", "ATLANTIC_WEST", True),
    Station("2375", "Belmullet", "ATLANTIC_WEST", True),
    Station("1575", "Malin Head", "ATLANTIC_NORTH", True),
)

# Assumed grams of CO2 per kWh of electricity for each fuel: round working figures, not published Irish ones. Imports and
# lifecycle emissions are left out. "Coal" and "peat" are the source's labels, not proof of what was burned, so the findings
# file also gives the average with the peat treated as biomass and counted as zero.
CO2_G_PER_KWH: dict[str, float] = {
    "fossil_gas_mw": 400.0,
    "fossil_oil_mw": 730.0,
    "fossil_hard_coal_mw": 920.0,
    "fossil_peat_mw": 1060.0,
    "others_mw": 450.0,
    "wind_onshore_mw": 0.0,
    "hydro_ror_mw": 0.0,
    "hydro_pumped_gen_mw": 0.0,
}

FUEL_NAMES: dict[str, str] = {
    "fossil_gas_mw": "gas",
    "fossil_oil_mw": "oil",
    "fossil_hard_coal_mw": "coal",
    "fossil_peat_mw": "peat",
    "others_mw": "other fuels",
    "wind_onshore_mw": "wind",
    "hydro_ror_mw": "river hydro",
    "hydro_pumped_gen_mw": "pumped storage",
}

COAL = "fossil_hard_coal_mw"
# The source doesn't report coal at all in September 2026. From midnight on 1 October in Ireland, which is 23:00 UTC the
# evening before, it writes a zero when none ran.
COAL_REPORTED_FROM = "2026-09-30T23:00:00Z"


def required_fuels(half_hour: str) -> tuple[str, ...]:
    """Fuels that must all report, or all be blank, in a half-hour. Until coal starts, a missing coal figure counts as zero."""
    return tuple(f for f in CO2_G_PER_KWH if f != COAL or half_hour >= COAL_REPORTED_FROM)


# Limits for the nine checks
HALF_HOURS = 48
MIN_READINGS = 30
MIN_STATIONS = 5
MIN_DEMAND_MW = 1500.0
MAX_DEMAND_MW = 8000.0
# The most each fuel could plausibly generate: what's installed in Ireland, rounded up. docs/notes.md gives the sources
MAX_FUEL_MW: dict[str, float] = {
    "fossil_gas_mw": 4300.0,
    "fossil_oil_mw": 1300.0,
    "fossil_hard_coal_mw": 900.0,
    "fossil_peat_mw": 300.0,
    "others_mw": 700.0,
    "wind_onshore_mw": 6000.0,
    "hydro_ror_mw": 300.0,
    "hydro_pumped_gen_mw": 400.0,
}
MAX_PUMPING_MW = 400.0
MAX_TRADE_MW = 2000.0
# The highest half-hour in the 90 days is 544. One with nothing but coal or peat would break this limit
MAX_CO2_G_PER_KWH = 800.0
MAX_WIND_KT = 100.0
MIN_TEMP_C = -25.0
MAX_TEMP_C = 40.0


def data_dir() -> Path:
    return Path(os.environ.get("IRISH_GRID_DATA_DIR", str(REPO_ROOT / "data")))


def database_url() -> str:
    default = data_dir() / "warehouse" / "irish_grid.db"
    return os.environ.get("IRISH_GRID_DB_URL", f"sqlite:///{default.as_posix()}")


def broken_days_file() -> Path:
    """Written by scripts/break_source.py: which days the extract step should spoil, and how."""
    return data_dir() / "staging" / "broken_days.json"
