"""The README and the notes must match the saved results."""
from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

from irish_grid_pipeline.config import FUEL_NAMES, MAX_FUEL_MW, MAX_PUMPING_MW, MAX_TRADE_MW
from irish_grid_pipeline.extract import GRID_SERIES

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text(encoding="utf-8")
NOTES = (ROOT / "docs" / "notes.md").read_text(encoding="utf-8")
FINDINGS = json.loads((ROOT / "artifacts" / "findings.json").read_text(encoding="utf-8"))
DOCKER = json.loads((ROOT / "artifacts" / "docker_test.json").read_text(encoding="utf-8"))
LIVE = json.loads((ROOT / "artifacts" / "live_check.json").read_text(encoding="utf-8"))
INSTALLED = json.loads((ROOT / "artifacts" / "installed_power.json").read_text(encoding="utf-8"))["installed_mw"]


def must_say(text: str, *phrases: str) -> None:
    missing = [phrase for phrase in phrases if phrase not in text]
    assert not missing, f"These no longer match the saved results: {missing}"


def test_readme_matches_the_findings() -> None:
    demand, carbon = FINDINGS["demand"], FINDINGS["carbon_g_per_kwh"]
    peak = dt.datetime.fromisoformat(demand["peak_utc"])
    change = FINDINGS["windy_and_calm_days"]["calm_minus_windy"]
    must_say(
        README,
        f"averaged {round(demand['mean_mw'], -1):,.0f} MW and peaked at {round(demand['peak_mw'], -1):,.0f} MW",
        f"on {peak.day} {peak:%B} at {peak:%H:%M}",
        f"met {FINDINGS['wind_share_of_demand_pct']:.0f}% of demand",
        f"made up {FINDINGS['wind_share_of_reported_generation_pct']:.0f}% of the generation",
        f"r = {FINDINGS['correlations_across_the_90_days']['wind_speed_and_wind_output']:.2f}",
        f"My estimate is {carbon['average']:.0f} g",
        f"counted as zero, it's {carbon['if_the_peat_is_biomass_counted_as_zero']:.0f}",
    )
    # "Gas covers about a third of the missing wind, and imports rise almost as much"
    assert 0.30 < change["gas_mw"] / -change["wind_mw"] < 0.37
    assert 0.90 < change["net_imports_mw"] / change["gas_mw"] < 1
    # "About a quarter of demand isn't explained by the fuels and imports reported"
    assert 24 < FINDINGS["where_demand_was_met_gwh"]["unexplained_pct"] < 26


def test_readme_matches_the_docker_test() -> None:
    seconds = [f"{repair['seconds']:.0f}" for repair in DOCKER["repairs"]]
    same = len(set(seconds)) == 1
    repairs = f"each repair took about {seconds[0]} seconds" if same else f"the two repairs took {' and '.join(seconds)} seconds"
    must_say(
        README,
        f"the other {DOCKER['days_loaded_with_two_broken']} load",
        f"took about {DOCKER['backfill_seconds'] / 60:.0f} minutes, and {repairs}",
        f"actions/runs/{DOCKER['github_run_id']})",
        f"All {DOCKER['healthy_day_rerun']['rows_compared']} rows came back",
    )
    assert DOCKER["airflow_version"] == "3.4.1" and "Airflow 3 " in README
    shown = json.loads(re.search(r"```json\n(.*?)```", README, re.S).group(1))
    alert = next(a for a in DOCKER["alerts_received_by_webhook"] if a["text"] == shown["text"])
    assert shown.items() <= alert.items(), "The alert in the README isn't the one the listener received"


def test_notes_match_the_findings() -> None:
    met, carbon = FINDINGS["where_demand_was_met_gwh"], FINDINGS["carbon_g_per_kwh"]
    regimes = FINDINGS["windy_and_calm_days"]
    windy, calm, change = regimes["windy"], regimes["calm"], regimes["calm_minus_windy"]
    rows, fuels = FINDINGS["rows"], FINDINGS["generation_reported_by_fuel_gwh"]
    trade, below_zero = rows["half_hours_with_trade_on_days_missing_some"], FINDINGS["unexplained_below_zero"]
    lowest = dt.datetime.fromisoformat(below_zero["lowest_utc"])
    assert below_zero["half_hours"] == 9 and list(trade) == ["2026-10-23", "2026-10-24"]
    must_say(
        NOTES,
        f"Over the {rows['half_hours_with_demand_trade_and_fuels']:,} half-hours",
        f"Of these {rows['half_hours_with_demand_trade_and_fuels']:,} half-hours, {rows['of_those_with_every_fuel_reported']:,} report "
        f"every fuel, and {rows['of_those_with_coal_blank_counted_as_zero']:,} have coal blank",
        f"On 24 October only {trade['2026-10-24']} of the 48 half-hours have it, and on 23 October {trade['2026-10-23']}",
        f"In nine half-hours the unexplained part comes out below zero, and the lowest is {below_zero['lowest_mw']:.0f} MW "
        f"on {lowest.day} {lowest:%B}",
        *(
            f"| {name} | {met[key]:,.0f} | {100 * met[key] / met['demand']:.0f}% |"
            for name, key in {
                "Generation reported by fuel": "generation_reported_by_fuel",
                "Net imports": "net_imports",
                "Used for pumping": "used_for_pumping",
                "Unexplained": "unexplained",
            }.items()
        ),
        *(
            f"| {name} | {windy[key]:,.0f} | {calm[key]:,.0f} | {change[key]:+,.0f} |"
            for name, key in {
                "Wind": "wind_mw",
                "Gas": "gas_mw",
                "Net imports": "net_imports_mw",
                "Unexplained": "unexplained_mw",
                "Other fuels": "other_fuels_mw",
                "Used for pumping": "used_for_pumping_mw",
            }.items()
        ),
        f"| {windy['days']} windy days | {calm['days']} calm days |",
        f"The other {FINDINGS['days'] - windy['days'] - calm['days']} days",
        *(
            f"| {m['days']} | {m['mean_demand_mw']:,.0f} MW | {m['mean_temp_c']:.1f} °C | {m['atlantic_wind_kt']:.1f} knots | "
            f"{m['wind_share_of_reported_generation_pct']:.0f}% | {m['carbon_g_per_kwh']:.0f} g/kWh |"
            for m in FINDINGS["months"]
        ),
        f"The average is {carbon['average']:.0f} g",
        f"counted as zero | {carbon['if_the_peat_is_biomass_counted_as_zero']:.0f} |",
        f"carbon-free | {carbon['if_the_unexplained_electricity_were_carbon_free']:.0f} |",
        f"all gas | {carbon['if_it_were_all_gas']:.0f} |",
        f"all oil | {carbon['if_it_were_all_oil']:.0f} |",
        f"half-hours gives {carbon['plain_average_of_half_hours']:.0f}",
        f"in any half-hour was {carbon['highest_half_hour']:.0f} g",
        f"r = {FINDINGS['correlations_across_the_90_days']['heating_need_and_demand']:.2f}",
        f"r = {FINDINGS['correlations_across_the_90_days']['wind_share_and_carbon']:.2f}",
        f"{fuels['labelled_coal']:.1f} GWh as coal and {fuels['labelled_peat']:.0f} GWh as peat",
        f"{rows['half_hours'] - rows['half_hours_with_generation']} half-hours have no generation, "
        f"{rows['half_hours'] - rows['half_hours_with_demand']} have no demand and {rows['half_hours_with_neither']} have neither",
    )


def test_every_fuel_limit_is_above_the_data_and_what_is_installed() -> None:
    for fuel, limit in MAX_FUEL_MW.items():
        name, installed = FUEL_NAMES[fuel], INSTALLED[GRID_SERIES[fuel]]
        highest = FINDINGS["highest_half_hour_mw"][name]
        assert limit > 1.25 * highest and limit > installed, f"The limit for {name} is too low"
        known = f"{installed:,} MW" if fuel != "wind_onshore_mw" else "over 5,000 MW"
        must_say(NOTES, f"| {name.capitalize()} | {highest:,.0f} MW | {known} | {limit:,.0f} MW |")
    must_say(NOTES, f"the list says {INSTALLED['Wind onshore']:,} MW")
    must_say(NOTES, f"{MAX_PUMPING_MW:.0f} MW for pumping, {MAX_TRADE_MW:,.0f} MW of trade in either direction")


def test_notes_match_the_live_check() -> None:
    assert LIVE["day"] == "2026-10-15" and LIVE["checks_passed"] == 9 and LIVE["values_different"] == 0
    must_say(NOTES, f"about {LIVE['met_eireann_files']['total_mb']:.0f} MB")


def test_no_personal_paths_or_emails() -> None:
    personal = re.compile(r"[/\\]Users[/\\]|[\w.+-]+@(?!users\.noreply\.github\.com)[\w-]+\.\w+")
    folders = ("artifacts", "dags", "docker", "docs", "scripts", "src", "tests", ".github")
    files = [f for folder in folders for f in (ROOT / folder).rglob("*") if f.suffix in {".py", ".md", ".json", ".yml", ".sql", ".csv"}]
    files += [ROOT / name for name in ("README.md", "docker-compose.yml", "pyproject.toml", ".env.example")]
    ignored = {Path(__file__).resolve()}
    found = [f.relative_to(ROOT) for f in files if f not in ignored and personal.search(f.read_text(encoding="utf-8"))]
    assert not found, f"Personal path or email in {found}"
