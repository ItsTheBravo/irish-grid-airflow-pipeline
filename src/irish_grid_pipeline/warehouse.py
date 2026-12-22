"""Load a checked day and summarise it, in PostgreSQL (Docker) or SQLite (tests and the local run)."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
import uuid
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

from irish_grid_pipeline.config import database_url

TABLES: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS grid_half_hourly_observations (
        interval_start_utc TEXT PRIMARY KEY,
        obs_date TEXT NOT NULL,
        load_mw DOUBLE PRECISION,
        residual_load_mw DOUBLE PRECISION,
        wind_onshore_mw DOUBLE PRECISION,
        hydro_ror_mw DOUBLE PRECISION,
        hydro_pumped_gen_mw DOUBLE PRECISION,
        hydro_pumped_cons_mw DOUBLE PRECISION,
        fossil_gas_mw DOUBLE PRECISION,
        fossil_oil_mw DOUBLE PRECISION,
        fossil_peat_mw DOUBLE PRECISION,
        fossil_hard_coal_mw DOUBLE PRECISION,
        others_mw DOUBLE PRECISION,
        cross_border_mw DOUBLE PRECISION,
        total_domestic_gen_mw DOUBLE PRECISION,
        renewable_share_gen_pct DOUBLE PRECISION,
        renewable_share_load_pct DOUBLE PRECISION,
        direct_co2_tonnes_30m DOUBLE PRECISION,
        direct_co2_g_per_kwh DOUBLE PRECISION,
        loaded_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS weather_station_daily (
        obs_date TEXT NOT NULL,
        station_id TEXT NOT NULL,
        station_name TEXT NOT NULL,
        coastal_zone TEXT NOT NULL,
        is_atlantic_corridor INTEGER NOT NULL,
        max_temp_c DOUBLE PRECISION,
        min_temp_c DOUBLE PRECISION,
        mean_temp_c DOUBLE PRECISION,
        hdd_15_5c DOUBLE PRECISION,
        rain_mm DOUBLE PRECISION,
        pressure_cbl_hpa DOUBLE PRECISION,
        mean_wind_kt DOUBLE PRECISION,
        mean_wind_mps DOUBLE PRECISION,
        max_10min_wind_kt DOUBLE PRECISION,
        max_gust_kt DOUBLE PRECISION,
        sunshine_hours DOUBLE PRECISION,
        wind_quality_ind INTEGER NOT NULL,
        loaded_at_utc TEXT NOT NULL,
        PRIMARY KEY (obs_date, station_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_grid_weather_summary (
        obs_date TEXT PRIMARY KEY,
        populated_load_slots INTEGER NOT NULL,
        populated_gen_slots INTEGER NOT NULL,
        populated_trade_slots INTEGER NOT NULL,
        weather_stations_count INTEGER NOT NULL,
        total_demand_mwh DOUBLE PRECISION NOT NULL,
        mean_demand_mw DOUBLE PRECISION NOT NULL,
        peak_demand_mw DOUBLE PRECISION NOT NULL,
        peak_demand_utc TEXT NOT NULL,
        total_domestic_gen_mwh DOUBLE PRECISION NOT NULL,
        wind_onshore_mwh DOUBLE PRECISION NOT NULL,
        hydro_ror_mwh DOUBLE PRECISION NOT NULL,
        fossil_gas_mwh DOUBLE PRECISION NOT NULL,
        fossil_oil_peat_coal_mwh DOUBLE PRECISION NOT NULL,
        net_imports_mwh DOUBLE PRECISION,
        wind_share_of_gen_pct DOUBLE PRECISION NOT NULL,
        wind_share_of_demand_pct DOUBLE PRECISION NOT NULL,
        renewable_share_of_gen_pct DOUBLE PRECISION NOT NULL,
        direct_co2_tonnes DOUBLE PRECISION NOT NULL,
        direct_co2_g_per_kwh DOUBLE PRECISION NOT NULL,
        national_mean_wind_kt DOUBLE PRECISION NOT NULL,
        national_mean_wind_mps DOUBLE PRECISION NOT NULL,
        atlantic_mean_wind_kt DOUBLE PRECISION NOT NULL,
        max_station_gust_kt DOUBLE PRECISION,
        national_mean_temp_c DOUBLE PRECISION,
        national_hdd_15_5c DOUBLE PRECISION,
        summarized_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_audit_log (
        audit_id TEXT PRIMARY KEY,
        obs_date TEXT NOT NULL,
        run_id TEXT NOT NULL,
        grid_rows INTEGER NOT NULL,
        weather_rows INTEGER NOT NULL,
        recorded_at_utc TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_alerts (
        alert_id TEXT PRIMARY KEY,
        sent_at_utc TEXT NOT NULL,
        obs_date TEXT NOT NULL,
        step TEXT NOT NULL,
        run_id TEXT NOT NULL,
        try_number INTEGER NOT NULL,
        message TEXT NOT NULL,
        failed_checks_json TEXT NOT NULL,
        rerun_command TEXT NOT NULL
    )
    """,
)


def utc_now() -> str:
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


class Connection:
    """The same few calls for PostgreSQL and SQLite. The SQL uses `?`, which PostgreSQL's driver wants as `%s`."""

    def __init__(self, raw: Any, is_postgres: bool) -> None:
        self._raw = raw
        self.is_postgres = is_postgres

    def execute(self, sql: str, params: Sequence[Any] = ()) -> Any:
        return self._raw.execute(sql.replace("?", "%s") if self.is_postgres else sql, tuple(params))

    def rows(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        result = self.execute(sql, params)
        names = [column[0] for column in result.description]
        return [dict(zip(names, row, strict=True)) for row in result.fetchall()]

    def insert(self, table: str, rows: Sequence[dict[str, Any]]) -> None:
        for row in rows:
            self.execute(f"INSERT INTO {table} ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})", list(row.values()))


@contextmanager
def open_warehouse(url: str | None = None) -> Iterator[Connection]:
    """One transaction: everything inside is saved together, or not at all."""
    url = url or database_url()
    is_postgres = url.startswith("postgresql://")
    if is_postgres:
        import psycopg

        raw: Any = psycopg.connect(url)
    else:
        path = Path(url.removeprefix("sqlite:///"))
        path.parent.mkdir(parents=True, exist_ok=True)
        raw = sqlite3.connect(path)
    try:
        yield Connection(raw, is_postgres)
        raw.commit()
    except Exception:
        raw.rollback()
        raise
    finally:
        raw.close()


def create_tables(url: str | None = None) -> None:
    with open_warehouse(url) as conn:
        if conn.is_postgres:
            # Tasks that start together can collide on CREATE TABLE IF NOT EXISTS in PostgreSQL, so take turns
            conn.execute("SELECT pg_advisory_xact_lock(20260902)")
        for table in TABLES:
            conn.execute(table)


def save_alert(alert: dict[str, Any], *, url: str | None = None) -> None:
    create_tables(url)
    row = {
        "alert_id": alert["alert_id"],
        "sent_at_utc": alert["sent_at_utc"],
        "obs_date": alert["day"],
        "step": alert["step"],
        "run_id": alert["run_id"],
        "try_number": alert["try_number"],
        "message": alert["text"],
        "failed_checks_json": json.dumps(alert["failed_checks"], ensure_ascii=False),
        "rerun_command": alert["rerun_command"],
    }
    with open_warehouse(url) as conn:
        conn.insert("pipeline_alerts", [row])


def load_day(staged_path: str | Path, *, asked_for: str, sha256: str, url: str | None = None) -> dict[str, Any]:
    """Replace one day's rows in a single transaction. Refuse a file that changed after it was checked, or holds other days."""
    raw = Path(staged_path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha256:
        raise ValueError(f"{staged_path} changed after it was checked, so it was not loaded")
    payload = json.loads(raw)
    grid, weather = payload["grid_rows"], payload["weather_rows"]
    days = {str(r["obs_date"]) for r in [*grid, *weather]}
    if days != {asked_for}:
        raise ValueError(f"Asked to load {asked_for}, but the file holds {sorted(days)}")

    create_tables(url)
    loaded_at = {"loaded_at_utc": utc_now()}
    with open_warehouse(url) as conn:
        conn.execute("DELETE FROM grid_half_hourly_observations WHERE obs_date = ?", [asked_for])
        conn.execute("DELETE FROM weather_station_daily WHERE obs_date = ?", [asked_for])
        conn.insert("grid_half_hourly_observations", [r | loaded_at for r in grid])
        conn.insert(
            "weather_station_daily", [w | {"is_atlantic_corridor": int(w["is_atlantic_corridor"])} | loaded_at for w in weather]
        )
    return {"obs_date": asked_for, "grid_rows": len(grid), "weather_rows": len(weather)}


def _d(value: Any) -> Decimal:
    return Decimal(str(value))


def _round(value: Decimal) -> float:
    return float(value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _total(rows: list[dict[str, Any]], *columns: str) -> Decimal:
    return sum((_d(r[c]) for r in rows for c in columns), Decimal(0))


def _mean(rows: list[dict[str, Any]], column: str) -> Decimal | None:
    values = [_d(r[column]) for r in rows if r[column] is not None]
    return sum(values, Decimal(0)) / len(values) if values else None


def summarise_day(day: str, *, run_id: str = "manual", url: str | None = None) -> dict[str, Any]:
    """Work out one row for the day from the loaded rows. Totals cover reported half-hours only and are never scaled up."""
    half_hour = Decimal("0.5")
    with open_warehouse(url) as conn:
        grid = conn.rows("SELECT * FROM grid_half_hourly_observations WHERE obs_date = ? ORDER BY interval_start_utc", [day])
        weather = conn.rows("SELECT * FROM weather_station_daily WHERE obs_date = ? ORDER BY station_id", [day])
        if not grid or not weather:
            raise RuntimeError(f"Nothing loaded for {day}, so there is nothing to summarise")

        demand = [r for r in grid if r["load_mw"] is not None]
        generation = [r for r in grid if r["total_domestic_gen_mw"] is not None]
        trade = [r for r in grid if r["cross_border_mw"] is not None]
        # Wind's share of demand only uses half-hours that report both
        both = [r for r in demand if r["wind_onshore_mw"] is not None]
        atlantic = [w for w in weather if w["is_atlantic_corridor"]]

        peak = max(demand, key=lambda r: (r["load_mw"], r["interval_start_utc"]))
        total_mw = _total(generation, "total_domestic_gen_mw")
        co2_tonnes = _total(generation, "direct_co2_tonnes_30m")
        wind_kt = _mean(weather, "mean_wind_kt")
        temperature, heating = _mean(weather, "mean_temp_c"), _mean(weather, "hdd_15_5c")
        gusts = [w["max_gust_kt"] for w in weather if w["max_gust_kt"] is not None]

        summary = {
            "obs_date": day,
            "populated_load_slots": len(demand),
            "populated_gen_slots": len(generation),
            "populated_trade_slots": len(trade),
            "weather_stations_count": len(weather),
            "total_demand_mwh": _round(_total(demand, "load_mw") * half_hour),
            "mean_demand_mw": _round(_mean(demand, "load_mw")),
            "peak_demand_mw": _round(_d(peak["load_mw"])),
            "peak_demand_utc": peak["interval_start_utc"],
            "total_domestic_gen_mwh": _round(total_mw * half_hour),
            "wind_onshore_mwh": _round(_total(generation, "wind_onshore_mw") * half_hour),
            "hydro_ror_mwh": _round(_total(generation, "hydro_ror_mw") * half_hour),
            "fossil_gas_mwh": _round(_total(generation, "fossil_gas_mw") * half_hour),
            "fossil_oil_peat_coal_mwh": _round(
                _total(generation, "fossil_oil_mw", "fossil_peat_mw", "fossil_hard_coal_mw") * half_hour
            ),
            # Blank, not zero, if no trade figures arrived
            "net_imports_mwh": _round(_total(trade, "cross_border_mw") * half_hour) if trade else None,
            "wind_share_of_gen_pct": _round(_total(generation, "wind_onshore_mw") / total_mw * 100),
            "wind_share_of_demand_pct": _round(_total(both, "wind_onshore_mw") / _total(both, "load_mw") * 100),
            "renewable_share_of_gen_pct": _round(_total(generation, "wind_onshore_mw", "hydro_ror_mw") / total_mw * 100),
            "direct_co2_tonnes": _round(co2_tonnes),
            "direct_co2_g_per_kwh": _round(co2_tonnes * 1000 / (total_mw * half_hour)),
            "national_mean_wind_kt": _round(wind_kt),
            "national_mean_wind_mps": _round(wind_kt * Decimal("0.514444")),
            "atlantic_mean_wind_kt": _round(_mean(atlantic, "mean_wind_kt")),
            "max_station_gust_kt": max(gusts) if gusts else None,
            "national_mean_temp_c": _round(temperature) if temperature is not None else None,
            "national_hdd_15_5c": _round(heating) if heating is not None else None,
        }
        now = utc_now()
        conn.execute("DELETE FROM daily_grid_weather_summary WHERE obs_date = ?", [day])
        conn.insert("daily_grid_weather_summary", [summary | {"summarized_at_utc": now}])
        log = {"audit_id": str(uuid.uuid4()), "obs_date": day, "run_id": run_id, "grid_rows": len(grid)}
        conn.insert("pipeline_audit_log", [log | {"weather_rows": len(weather), "recorded_at_utc": now}])
    return summary
