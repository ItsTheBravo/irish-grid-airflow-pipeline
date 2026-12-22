"""Read one day from the saved source files, or live from Energy-Charts and Met Éireann, and write it to one staged file."""
from __future__ import annotations

import csv
import datetime as dt
import gzip
import hashlib
import io
import json
import os
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from irish_grid_pipeline.config import (
    ARCHIVE_DIR,
    ARTIFACTS_DIR,
    CO2_G_PER_KWH,
    COAL,
    ENERGY_CHARTS_URL,
    HEATING_BASE_C,
    KNOTS_TO_MPS,
    MET_EIREANN_URL,
    STATIONS,
    Station,
    broken_days_file,
    data_dir,
    required_fuels,
)

GRID_FILE = ARCHIVE_DIR / "entsoe_ie_public_power_20260902_20261130.json.gz"
WEATHER_FILE = ARCHIVE_DIR / "met_eireann_synoptic_daily_20260902_20261130.csv.gz"
MANIFEST_FILE = ARTIFACTS_DIR / "source_archive_manifest.json"
RETRYABLE_HTTP_CODES = {429, 500, 502, 503, 504}
MAX_RETRY_AFTER_SECONDS = 90.0

# Our column name for each Energy-Charts series
GRID_SERIES: dict[str, str] = {
    "load_mw": "Load",
    "residual_load_mw": "Residual load",
    "wind_onshore_mw": "Wind onshore",
    "hydro_ror_mw": "Hydro Run-of-River",
    "hydro_pumped_gen_mw": "Hydro pumped storage",
    "hydro_pumped_cons_mw": "Hydro pumped storage consumption",
    "fossil_gas_mw": "Fossil gas",
    "fossil_oil_mw": "Fossil oil",
    "fossil_peat_mw": "Fossil peat",
    "fossil_hard_coal_mw": "Fossil hard coal",
    "others_mw": "Others",
    "cross_border_mw": "Cross border electricity trading",
    "renewable_share_gen_pct": "Renewable share of generation",
    "renewable_share_load_pct": "Renewable share of load",
}


def http_get_text(url: str, *, timeout: int = 25, max_attempts: int = 4) -> str:
    """Fetch text over HTTPS. After a failure, wait longer each time, or for as long as the server's Retry-After asks."""
    ctx = ssl.create_default_context()
    headers = {"User-Agent": "irish-grid-airflow-pipeline/0.1 (open-data research; CC BY 4.0)"}
    for attempt in range(1, max_attempts + 1):
        delay = min(1.5 * (2 ** (attempt - 1)), 12.0)
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout, context=ctx) as resp:
                return resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            if exc.code not in RETRYABLE_HTTP_CODES or attempt == max_attempts:
                raise
            asked = (exc.headers.get("Retry-After") or "").strip() if exc.headers else ""
            if asked.isdigit():
                delay = min(float(asked), MAX_RETRY_AFTER_SECONDS)
        except (urllib.error.URLError, TimeoutError):
            if attempt == max_attempts:
                raise
        time.sleep(delay)
    raise RuntimeError(f"No attempts were made for {url}")


def name_repeated_columns(header: list[str]) -> list[str]:
    """Met Éireann uses the column name `ind` six times. Name each one after the reading it describes, the column to its right."""
    names = [c.strip() for c in header]
    return [f"ind_{names[i + 1]}" if name == "ind" and i + 1 < len(names) else name for i, name in enumerate(names)]


def _number(value: Any) -> float | None:
    text = "" if value is None else str(value).strip()
    return float(text) if text else None


def parse_station_file(
    text: str, station: Station, *, start: dt.date | None = None, end: dt.date | None = None
) -> list[dict[str, Any]]:
    """Read a Met Éireann daily file: skip the notes at the top, then keep the days asked for."""
    lines = text.splitlines()
    header_at = next((i for i, line in enumerate(lines) if line.startswith("date,")), None)
    if header_at is None:
        raise ValueError(f"No header row in the Met Éireann file for station {station.station_id}")
    header, *rows = csv.reader(io.StringIO("\n".join(lines[header_at:])))
    names = name_repeated_columns(header)

    parsed = []
    for row in rows:
        if not row or not row[0].strip():
            continue
        rec = dict(zip(names, row, strict=False))
        day = dt.datetime.strptime(rec["date"].strip(), "%d-%b-%Y").date()
        if (start and day < start) or (end and day > end):
            continue
        max_t, min_t, wind_kt = _number(rec.get("maxtp")), _number(rec.get("mintp")), _number(rec.get("wdsp"))
        mean_t = round((max_t + min_t) / 2.0, 2) if max_t is not None and min_t is not None else None
        parsed.append(
            {
                "obs_date": day.isoformat(),
                "station_id": station.station_id,
                "station_name": station.name,
                "coastal_zone": station.zone,
                "is_atlantic_corridor": station.is_atlantic,
                "max_temp_c": max_t,
                "min_temp_c": min_t,
                "mean_temp_c": mean_t,
                "hdd_15_5c": round(max(0.0, HEATING_BASE_C - mean_t), 2) if mean_t is not None else None,
                "rain_mm": _number(rec.get("rain")),
                "pressure_cbl_hpa": _number(rec.get("cbl")),
                "mean_wind_kt": wind_kt,
                "mean_wind_mps": round(wind_kt * KNOTS_TO_MPS, 3) if wind_kt is not None else None,
                "max_10min_wind_kt": _number(rec.get("hm")),
                "max_gust_kt": _number(rec.get("hg")),
                "sunshine_hours": _number(rec.get("sun")),
                "wind_quality_ind": int(_number(rec.get("ind_hm")) or 0),
            }
        )
    return parsed


def _generation_totals(row: dict[str, Any]) -> dict[str, float | None]:
    """Total generation and carbon for one half-hour, but only if every fuel reported. A gap never counts as zero output."""
    if any(row[fuel] is None for fuel in CO2_G_PER_KWH):
        return {"total_domestic_gen_mw": None, "direct_co2_tonnes_30m": None, "direct_co2_g_per_kwh": None}
    total_mw = round(sum(row[fuel] for fuel in CO2_G_PER_KWH), 3)
    co2_tonnes = round(sum(row[fuel] * 0.5 * grams / 1000.0 for fuel, grams in CO2_G_PER_KWH.items()), 6)
    return {
        "total_domestic_gen_mw": total_mw,
        "direct_co2_tonnes_30m": co2_tonnes,
        "direct_co2_g_per_kwh": round(co2_tonnes * 1000.0 / (total_mw * 0.5), 2) if total_mw > 0 else None,
    }


def grid_rows_for_day(raw: dict[str, Any], day: str) -> list[dict[str, Any]]:
    """Turn an Energy-Charts reply into one row per half-hour of the given UTC day."""
    series = {p["name"]: p["data"] for p in raw.get("production_types", [])}
    rows = []
    for i, epoch in enumerate(raw.get("unix_seconds", [])):
        start = dt.datetime.fromtimestamp(int(epoch), dt.UTC)
        if start.date().isoformat() != day:
            continue
        row: dict[str, Any] = {"interval_start_utc": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "obs_date": day}
        for column, name in GRID_SERIES.items():
            values = series.get(name, [])
            row[column] = _number(values[i]) if i < len(values) else None
        if row[COAL] is None and all(row[fuel] is not None for fuel in required_fuels(row["interval_start_utc"])):
            row[COAL] = 0.0  # September: the source reported every other fuel, but not coal
        rows.append(row | _generation_totals(row))
    return sorted(rows, key=lambda r: r["interval_start_utc"])


def verify_saved_files() -> dict[str, Any]:
    """Check both saved source files against the SHA-256 checksums recorded when they were downloaded."""
    manifest = json.loads(MANIFEST_FILE.read_text(encoding="utf-8"))
    for key, path in (("entsoe_ie_grid", GRID_FILE), ("met_eireann_weather", WEATHER_FILE)):
        actual, expected = hashlib.sha256(path.read_bytes()).hexdigest(), manifest["archives"][key]["sha256"]
        if actual != expected:
            raise RuntimeError(f"{path.name} has changed since it was saved: expected {expected}, got {actual}")
    return manifest


def _read_saved(day: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    verify_saved_files()
    grid = grid_rows_for_day(json.loads(gzip.decompress(GRID_FILE.read_bytes())), day)
    text_columns = {"obs_date", "station_id", "station_name", "coastal_zone"}
    weather = []
    for rec in csv.DictReader(io.StringIO(gzip.decompress(WEATHER_FILE.read_bytes()).decode("utf-8"))):
        if rec["obs_date"] == day:
            row: dict[str, Any] = {k: v if k in text_columns else None for k, v in rec.items()}
            row |= {k: _number(v) for k, v in rec.items() if k not in text_columns and k != "is_atlantic_corridor"}
            row["is_atlantic_corridor"] = rec["is_atlantic_corridor"].lower() == "true"
            row["wind_quality_ind"] = int(row["wind_quality_ind"] or 0)
            weather.append(row)
    return grid, weather


def _read_live(day: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Meant for a few days at a time: Met Éireann publishes each station's whole history as one file, so every day downloads all six."""
    query = urllib.parse.urlencode({"country": "ie", "start": f"{day}T00:00Z", "end": f"{day}T23:59Z"})
    grid = grid_rows_for_day(json.loads(http_get_text(f"{ENERGY_CHARTS_URL}?{query}")), day)
    date = dt.date.fromisoformat(day)
    weather = []
    for station in STATIONS:
        text = http_get_text(f"{MET_EIREANN_URL}/dly{station.station_id}.csv")
        weather += parse_station_file(text, station, start=date, end=date)
    return grid, weather


def _spoil(grid: list[dict[str, Any]], how: str) -> list[dict[str, Any]]:
    """Break a day on purpose, for the failure test. See scripts/break_source.py."""
    if how == "incomplete":
        return grid[:6]
    if how == "wrong":
        noon = grid[24] | {"wind_onshore_mw": -145.0}
        return [*grid[:24], noon, *grid[25:]]
    raise ValueError(f"Unknown way to break a day: {how}")


def extract_day(day: str, *, source: str | None = None, staging_root: Path | None = None) -> Path:
    """Read one UTC day (YYYY-MM-DD) from both sources and write it to one staged file. Running it again replaces the file."""
    dt.date.fromisoformat(day)
    source = source or os.environ.get("IRISH_GRID_SOURCE", "saved")
    if source not in ("saved", "live"):
        raise ValueError(f"IRISH_GRID_SOURCE must be 'saved' or 'live', not {source!r}")
    grid, weather = _read_saved(day) if source == "saved" else _read_live(day)

    broken_days = json.loads(broken_days_file().read_text(encoding="utf-8")) if broken_days_file().exists() else {}
    if day in broken_days:
        grid = _spoil(grid, broken_days[day])

    payload = {
        "obs_date": day,
        "extracted_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": source,
        "broken_on_purpose": broken_days.get(day),
        "grid_rows": grid,
        "weather_rows": sorted(weather, key=lambda r: r["station_id"]),
    }
    out = (staging_root or data_dir() / "staging" / "raw") / day / "daily_extract.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return out
