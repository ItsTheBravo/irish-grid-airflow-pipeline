"""Load all 90 days into SQLite without Airflow, then save the findings file, the chart and the diagram.

    python scripts/export_findings_and_charts.py
"""
from __future__ import annotations

import datetime as dt
import json
import math
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from irish_grid_pipeline.config import (  # noqa: E402
    ARTIFACTS_DIR,
    CO2_G_PER_KWH,
    COAL,
    COAL_REPORTED_FROM,
    FIRST_DAY,
    FUEL_NAMES,
    LAST_DAY,
    data_dir,
)
from irish_grid_pipeline.extract import extract_day  # noqa: E402
from irish_grid_pipeline.validate import check_staged_file  # noqa: E402
from irish_grid_pipeline.warehouse import load_day, open_warehouse, summarise_day, utc_now  # noqa: E402

IMG_DIR = ROOT / "docs" / "img"
DATABASE_FILE = data_dir() / "warehouse" / "irish_grid.db"
DATABASE = f"sqlite:///{DATABASE_FILE.as_posix()}"
WINDY_KT, CALM_KT = 15.0, 9.0
INK, SOFT, LINE, PAPER = "#1F2933", "#52606D", "#CBD2D9", "#FFFFFF"
BLUE, GREEN, RED, GREY, GOLD = "#1F618D", "#1E8449", "#B03A2E", "#7B8794", "#B7791F"
Row = dict[str, Any]


def load_all_days() -> None:
    """The same extract, check, load and summarise code that Airflow runs, one day after another, into a new database."""
    DATABASE_FILE.unlink(missing_ok=True)
    day, last = dt.date.fromisoformat(FIRST_DAY), dt.date.fromisoformat(LAST_DAY)
    while day <= last:
        date = day.isoformat()
        staged = extract_day(date, source="saved")
        checked = check_staged_file(staged, asked_for=date)
        load_day(staged, asked_for=date, sha256=checked["sha256"], url=DATABASE)
        summarise_day(date, run_id="local", url=DATABASE)
        day += dt.timedelta(days=1)


def total(rows: list[Row], *columns: str) -> float:
    return math.fsum(r[c] for r in rows for c in columns)


def mean(rows: list[Row], column: str) -> float:
    return total(rows, column) / len(rows)


def gwh(rows: list[Row], *columns: str) -> float:
    """Half-hours of MW to GWh."""
    return total(rows, *columns) / 2 / 1000


def correlation(xs: list[float], ys: list[float]) -> float:
    mx, my = math.fsum(xs) / len(xs), math.fsum(ys) / len(ys)
    top = math.fsum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    return top / math.sqrt(math.fsum((x - mx) ** 2 for x in xs) * math.fsum((y - my) ** 2 for y in ys))


def daily_averages(half_hours: list[Row], weather: list[Row]) -> list[Row]:
    """Daily figures before rounding. They use averages, not totals, so a day with gaps doesn't look like a calm one."""
    grid_by_day, weather_by_day = defaultdict(list), defaultdict(list)
    for r in half_hours:
        grid_by_day[r["obs_date"]].append(r)
    for w in weather:
        weather_by_day[w["obs_date"]].append(w)
    days = []
    for day, rows in sorted(grid_by_day.items()):
        demand = [r for r in rows if r["load_mw"] is not None]
        fuels = [r for r in rows if r["total_domestic_gen_mw"] is not None]
        stations = weather_by_day[day]
        days.append(
            {
                "day": day,
                "demand_mw": mean(demand, "load_mw"),
                "wind_mw": mean(fuels, "wind_onshore_mw"),
                "wind_share": 100 * total(fuels, "wind_onshore_mw") / total(fuels, "total_domestic_gen_mw"),
                "co2_g_per_kwh": 2000 * total(fuels, "direct_co2_tonnes_30m") / total(fuels, "total_domestic_gen_mw"),
                "wind_kt": mean(stations, "mean_wind_kt"),
                "atlantic_kt": mean([s for s in stations if s["is_atlantic_corridor"]], "mean_wind_kt"),
                "temp_c": mean(stations, "mean_temp_c"),
                "heating": mean(stations, "hdd_15_5c"),
            }
        )
    return days


def unexplained_mw(row: Row) -> float:
    """Demand, plus the electricity used for pumping, less the fuels and net imports reported. Pumping is a negative number."""
    return row["load_mw"] - row["total_domestic_gen_mw"] - row["cross_border_mw"] - row["hydro_pumped_cons_mw"]


def windy_or_calm(rows: list[Row], days: list[Row]) -> dict[str, float]:
    """Average MW on the given days, over the half-hours with demand, trade and a fuel breakdown. The parts add up to demand."""
    dates = {d["day"] for d in days}
    rows = [r for r in rows if r["obs_date"] in dates]
    out = {
        "demand_mw": mean(rows, "load_mw"),
        "wind_mw": mean(rows, "wind_onshore_mw"),
        "gas_mw": mean(rows, "fossil_gas_mw"),
        "other_fuels_mw": mean(rows, "total_domestic_gen_mw") - mean(rows, "wind_onshore_mw") - mean(rows, "fossil_gas_mw"),
        "net_imports_mw": mean(rows, "cross_border_mw"),
        "used_for_pumping_mw": mean(rows, "hydro_pumped_cons_mw"),
    }
    out["unexplained_mw"] = math.fsum(unexplained_mw(r) for r in rows) / len(rows)
    return {"days": len(days), "half_hours": len(rows), "atlantic_wind_kt": mean(days, "atlantic_kt")} | out


def work_out_findings() -> tuple[Row, list[Row]]:
    with open_warehouse(DATABASE) as conn:
        half_hours = conn.rows("SELECT * FROM grid_half_hourly_observations ORDER BY interval_start_utc")
        weather = conn.rows("SELECT * FROM weather_station_daily ORDER BY obs_date, station_id")
    days = daily_averages(half_hours, weather)
    demand = [r for r in half_hours if r["load_mw"] is not None]
    fuels = [r for r in half_hours if r["total_domestic_gen_mw"] is not None]
    both = [r for r in demand if r["wind_onshore_mw"] is not None]
    full = [r for r in fuels if r["load_mw"] is not None and r["cross_border_mw"] is not None]
    peak = max(demand, key=lambda r: r["load_mw"])

    generated = gwh(fuels, "total_domestic_gen_mw")
    co2_kt = total(fuels, "direct_co2_tonnes_30m") / 1000
    peat_kt = gwh(fuels, "fossil_peat_mw") * CO2_G_PER_KWH["fossil_peat_mw"] / 1000

    unexplained = math.fsum(unexplained_mw(r) for r in full) / 2 / 1000
    lowest = min(full, key=unexplained_mw)
    trade_by_day = defaultdict(int)
    for r in half_hours:
        trade_by_day[r["obs_date"]] += r["cross_border_mw"] is not None
    full_co2_kt = total(full, "direct_co2_tonnes_30m") / 1000
    supplied = gwh(full, "total_domestic_gen_mw") + unexplained

    windy = windy_or_calm(full, [d for d in days if d["atlantic_kt"] >= WINDY_KT])
    calm = windy_or_calm(full, [d for d in days if d["atlantic_kt"] < CALM_KT])

    months = []
    for month in sorted({d["day"][:7] for d in days}):
        in_month = [d for d in days if d["day"].startswith(month)]
        month_fuels = [r for r in fuels if r["obs_date"].startswith(month)]
        months.append(
            {
                "month": month,
                "days": len(in_month),
                "mean_demand_mw": mean([r for r in demand if r["obs_date"].startswith(month)], "load_mw"),
                "mean_temp_c": mean(in_month, "temp_c"),
                "atlantic_wind_kt": mean(in_month, "atlantic_kt"),
                "wind_share_of_reported_generation_pct": 100
                * total(month_fuels, "wind_onshore_mw")
                / total(month_fuels, "total_domestic_gen_mw"),
                "carbon_g_per_kwh": 2000
                * total(month_fuels, "direct_co2_tonnes_30m")
                / total(month_fuels, "total_domestic_gen_mw"),
            }
        )

    findings = {
        "generated_at_utc": utc_now(),
        "first_day": days[0]["day"],
        "last_day": days[-1]["day"],
        "days": len(days),
        "rows": {
            "half_hours": len(half_hours),
            "half_hours_with_demand": len(demand),
            "half_hours_with_generation": len(fuels),
            "half_hours_with_neither": sum(
                r["load_mw"] is None and r["total_domestic_gen_mw"] is None for r in half_hours
            ),
            "half_hours_with_demand_trade_and_fuels": len(full),
            "of_those_with_every_fuel_reported": sum(r["interval_start_utc"] >= COAL_REPORTED_FROM for r in full),
            "of_those_with_coal_blank_counted_as_zero": sum(r["interval_start_utc"] < COAL_REPORTED_FROM for r in full),
            "half_hours_with_trade_on_days_missing_some": {day: n for day, n in trade_by_day.items() if n < 48},
            "station_days": len(weather),
        },
        "demand": {
            "mean_mw": mean(demand, "load_mw"),
            "peak_mw": peak["load_mw"],
            "peak_utc": peak["interval_start_utc"],
        },
        "generation_reported_by_fuel_gwh": {
            "total": generated,
            "wind": gwh(fuels, "wind_onshore_mw"),
            "gas": gwh(fuels, "fossil_gas_mw"),
            "oil": gwh(fuels, "fossil_oil_mw"),
            "labelled_peat": gwh(fuels, "fossil_peat_mw"),
            "labelled_coal": gwh(fuels, COAL),
            "other": gwh(fuels, "others_mw"),
            "river_hydro": gwh(fuels, "hydro_ror_mw"),
            "pumped_storage": gwh(fuels, "hydro_pumped_gen_mw"),
        },
        "highest_half_hour_mw": {name: max(r[fuel] for r in fuels) for fuel, name in FUEL_NAMES.items()},
        "wind_share_of_demand_pct": 100 * total(both, "wind_onshore_mw") / total(both, "load_mw"),
        "wind_share_of_reported_generation_pct": 100 * gwh(fuels, "wind_onshore_mw") / generated,
        "where_demand_was_met_gwh": {
            "demand": gwh(full, "load_mw"),
            "generation_reported_by_fuel": gwh(full, "total_domestic_gen_mw"),
            "net_imports": gwh(full, "cross_border_mw"),
            "used_for_pumping": gwh(full, "hydro_pumped_cons_mw"),
            "unexplained": unexplained,
            "unexplained_pct": 100 * unexplained / gwh(full, "load_mw"),
        },
        "unexplained_below_zero": {
            "half_hours": sum(unexplained_mw(r) < 0 for r in full),
            "lowest_mw": unexplained_mw(lowest),
            "lowest_utc": lowest["interval_start_utc"],
        },
        "windy_and_calm_days": {
            "windy_means": f"the four Atlantic stations averaged {WINDY_KT:g} knots or more",
            "calm_means": f"they averaged under {CALM_KT:g} knots",
            "windy": windy,
            "calm": calm,
            "calm_minus_windy": {k: calm[k] - windy[k] for k in windy if k.endswith("_mw")},
        },
        "carbon_g_per_kwh": {
            "average": 1000 * co2_kt / generated,
            "if_the_peat_is_biomass_counted_as_zero": 1000 * (co2_kt - peat_kt) / generated,
            "if_the_unexplained_electricity_were_carbon_free": 1000 * full_co2_kt / supplied,
            "if_it_were_all_gas": (1000 * full_co2_kt + unexplained * CO2_G_PER_KWH["fossil_gas_mw"]) / supplied,
            "if_it_were_all_oil": (1000 * full_co2_kt + unexplained * CO2_G_PER_KWH["fossil_oil_mw"]) / supplied,
            "plain_average_of_half_hours": mean(fuels, "direct_co2_g_per_kwh"),
            "highest_half_hour": max(r["direct_co2_g_per_kwh"] for r in fuels),
            "assumed_factors": CO2_G_PER_KWH,
        },
        "correlations_across_the_90_days": {
            "wind_speed_and_wind_output": correlation([d["wind_kt"] for d in days], [d["wind_mw"] for d in days]),
            "heating_need_and_demand": correlation([d["heating"] for d in days], [d["demand_mw"] for d in days]),
            "wind_share_and_carbon": correlation([d["wind_share"] for d in days], [d["co2_g_per_kwh"] for d in days]),
        },
        "months": months,
    }
    return rounded(findings), days


def rounded(value: Any, places: int = 2) -> Any:
    if isinstance(value, dict):
        return {k: rounded(v, 4 if k == "correlations_across_the_90_days" else places) for k, v in value.items()}
    if isinstance(value, list):
        return [rounded(v, places) for v in value]
    return round(value, places) if isinstance(value, float) else value


def draw_diagram(rows: dict[str, int], days: int) -> None:
    fig, ax = plt.subplots(figsize=(13.6, 4.7), dpi=150)
    ax.set_xlim(0, 136)
    ax.set_ylim(0, 47)
    ax.axis("off")

    def box(x: float, y: float, w: float, h: float, title: str, body: str, colour: str) -> None:
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.2,rounding_size=1.2", fc=PAPER, ec=colour, lw=1.8))
        ax.text(x + w / 2, y + h - 3.2, title, ha="center", va="center", fontsize=11.5, fontweight="bold", color=colour)
        ax.text(x + w / 2, y + (h - 5) / 2, body, ha="center", va="center", fontsize=9.6, color=INK, linespacing=1.45)

    def arrow(start: tuple[float, float], end: tuple[float, float]) -> None:
        ax.add_patch(FancyArrowPatch(start, end, arrowstyle="-|>", mutation_scale=14, lw=1.6, color=SOFT, shrinkA=0, shrinkB=0))

    box(1, 20, 26, 16, "Saved open data", "Grid: Energy-Charts\nWeather: Met Éireann\n90 days, kept in this repo", GREY)
    box(33, 20, 15, 16, "Extract", "Reads\none day", BLUE)
    box(54, 20, 15, 16, "Check", "Nine checks\non that day", BLUE)
    box(75, 20, 15, 16, "Load", "Replaces that\nday's rows", BLUE)
    counts = f"{rows['half_hours']:,} half-hours\n{rows['station_days']} station-days\n{days} daily rows"
    box(96, 20, 18, 16, "PostgreSQL", counts, GREEN)
    box(120, 20, 15, 16, "Summarise", "One row\nfor the day", BLUE)
    box(47, 1, 29, 12, "Alert, if a check fails", "What was wrong, and the\ncommand to rerun that day", RED)
    for left in (27.4, 48.4, 69.4, 90.4):
        arrow((left, 28), (left + 5.2, 28))
    arrow((114.4, 30.5), (119.6, 30.5))
    arrow((119.6, 25.5), (114.4, 25.5))
    arrow((61.5, 19.6), (61.5, 13.6))
    ax.text(33, 43.6, "Each day goes through the four blue steps separately.", fontsize=10.5, color=SOFT, va="center")
    ax.plot([33, 135], [40.6, 40.6], color=LINE, lw=1.2)
    fig.savefig(IMG_DIR / "architecture.png", facecolor=PAPER, bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)


def draw_chart(findings: Row, days: list[Row]) -> None:
    fig, (left, right) = plt.subplots(1, 2, figsize=(13.2, 5.0), dpi=150, gridspec_kw={"wspace": 0.16})
    r = findings["correlations_across_the_90_days"]["wind_speed_and_wind_output"]
    left.scatter([d["wind_kt"] for d in days], [d["wind_mw"] for d in days], s=40, color=BLUE, alpha=0.75, edgecolors=PAPER, linewidths=0.6)
    left.set_title(f"More wind, more wind power (r = {r:.2f})", fontsize=12.5, fontweight="bold", color=INK, loc="left", pad=10)
    left.set_xlabel("Average wind speed at six weather stations, knots", fontsize=9.6, color=SOFT)
    left.set_ylabel("Average wind power, MW", fontsize=9.6, color=SOFT)
    left.set_ylim(0, 3300)
    left.set_xlim(0, None)
    left.grid(axis="y", color=LINE, lw=0.8)

    regimes = findings["windy_and_calm_days"]
    names = {"wind_mw": "Wind", "gas_mw": "Gas", "net_imports_mw": "Net imports", "unexplained_mw": "Unexplained"}
    for shift, key, colour in ((-0.2, "windy", BLUE), (0.2, "calm", GOLD)):
        values = [regimes[key][column] for column in names]
        bars = right.bar([i + shift for i in range(len(names))], values, width=0.37, color=colour)
        right.bar_label(bars, [f"{v:,.0f}" for v in values], padding=2, fontsize=9.6, color=INK)
        right.bar(0, 0, color=colour, label=f"{regimes[key]['days']} {key} days")
    right.set_title("On calm days, gas and imports both rise", fontsize=12.5, fontweight="bold", color=INK, loc="left", pad=10)
    right.set_xticks(range(len(names)), list(names.values()), fontsize=10, color=INK)
    right.set_ylim(0, 2700)
    right.set_yticks([])
    right.legend(frameon=False, fontsize=10, loc="upper right")
    right.set_xlabel("Average MW", fontsize=9.6, color=SOFT)
    for ax in (left, right):
        for side in ("top", "right", "left"):
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(LINE)
        ax.tick_params(length=0, labelcolor=INK)
        ax.set_axisbelow(True)
    note = (
        "Left: one dot for each of the 90 days, 2 September to 30 November 2026. "
        f"Windy: the four Atlantic stations averaged {WINDY_KT:g} knots or more. Calm: under {CALM_KT:g}."
    )
    fig.text(0.125, -0.035, note, fontsize=9.2, color=SOFT)
    fig.savefig(IMG_DIR / "wind_gas_and_imports.png", facecolor=PAPER, bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)


def main() -> None:
    load_all_days()
    findings, days = work_out_findings()
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    (ARTIFACTS_DIR / "findings.json").write_text(json.dumps(findings, indent=2) + "\n", encoding="utf-8", newline="\n")
    draw_diagram(findings["rows"], findings["days"])
    draw_chart(findings, days)
    print(json.dumps({k: v for k, v in findings.items() if k != "months"}, indent=2))


if __name__ == "__main__":
    main()
