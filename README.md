# Irish electricity pipeline: Airflow 3 and PostgreSQL on Docker

[![CI](https://github.com/ItsTheBravo/irish-grid-airflow-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ItsTheBravo/irish-grid-airflow-pipeline/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A pipeline for Ireland's electricity grid, run here over 90 days of saved data, not on a live schedule. It checks each day before loading it. If a day fails any of the nine checks, the pipeline stops that day, raises an alert and lets you rerun just that day.

## What happens when a day goes bad

GitHub runs this test every time the code changes. It uses real Airflow and PostgreSQL, and data files saved in this repo.

**1. Two of the 90 days are broken on purpose.** 14 November is incomplete: only 6 of its 48 half-hours are there, as if the rest hadn't arrived yet. 15 November has a wind reading of -145 MW, which is impossible.

**2. Both are stopped, and the other 88 load.** Each column below is one day.

![Airflow after loading 90 days: 88 green columns, and two red ones stopped at the check step](docs/img/airflow_caught_failure.png)

**3. Each bad day raises an alert** that says what's wrong and how to rerun it:

```json
{
  "text": "14 November 2026 was not loaded, because it failed 2 of 9 checks.",
  "failed_checks": [
    {"check": "all_48_half_hours", "reason": "6 of 48 half-hours arrived"},
    {"check": "enough_readings", "reason": "6 half-hours have demand and 6 have generation, at least 30 of each needed"}
  ],
  "rerun_command": "airflow backfill create --dag-id irish_grid_pipeline --from-date 2026-11-14 --to-date 2026-11-14 --reprocess-behavior failed",
  "sent_at_utc": "2026-12-22T20:16:36Z"
}
```

That is a real one, with a few fields left out. It's posted to a small listener that stands in for a real channel. No Slack or Teams channel is connected, so nobody is messaged.

**4. Once the source is fixed, only those two days run again.**

![Airflow after the repair: all 90 columns are green](docs/img/airflow_green_backfill.png)

Loading the 90 days took about 4 minutes, and the two repairs took 4 and 6 seconds. The pictures, the alert and the times all come from [this CI run](https://github.com/ItsTheBravo/irish-grid-airflow-pipeline/actions/runs/51156635007), and the results are saved in [docker_test.json](artifacts/docker_test.json).

## What the data shows

- **Demand** averaged 4,240 MW and peaked at 5,910 MW, on 16 November at 17:30.
- **Wind** met 35% of demand. It made up 54% of the generation that's reported by fuel.
- **Wind power follows wind speed closely** (r = 0.91, where 1 is a perfect match).
- **On calm days, gas and imports both rise.** Gas covers about a third of the missing wind, and imports rise almost as much.

![Wind power against wind speed, and wind, gas, imports and unexplained demand on windy and calm days](docs/img/wind_gas_and_imports.png)

These figures come from the same code loading the 90 days into SQLite, a small local database, not from the Docker run.

## How it works

![Saved data goes through extract, check, load and summarise, with an alert if a check fails](docs/img/architecture.png)

- **Airflow** runs the steps, retries them if they fail, and keeps a record of every day. **Docker** starts everything with one command.
- **The nine checks** ask if the whole day arrived, if the readings are possible, and if it's the right day.
- **Loading replaces the day.** Old rows go and new ones arrive together, so running a day twice leaves the same data.

## Run it

You need Docker with at least 4 GB of memory. No account or key. On Linux only, run `echo "AIRFLOW_UID=$(id -u)" > .env` before the last command.

```bash
git clone https://github.com/ItsTheBravo/irish-grid-airflow-pipeline.git
cd irish-grid-airflow-pipeline
docker compose up -d --wait
```

Airflow is then at http://localhost:8080. There's no login, because only your own machine can reach it.

**To repeat the test above, start clean.** Airflow skips days that have already run, so if you've loaded any, run `docker compose down -v` and start again first. Then break two days and load all 90:

```bash
docker compose exec airflow-scheduler python scripts/break_source.py --incomplete 2026-11-14 --wrong 2026-11-15
docker compose exec airflow-scheduler airflow backfill create --dag-id irish_grid_pipeline --from-date 2026-09-02 --to-date 2026-11-30 --max-active-runs 8
```

When every column has finished, wait 30 seconds, then read the alerts, fix the source and rerun the days that failed:

```bash
docker compose logs alert-listener
docker compose exec airflow-scheduler python scripts/break_source.py --fix
docker compose exec airflow-scheduler airflow backfill create --dag-id irish_grid_pipeline --from-date 2026-09-02 --to-date 2026-11-30 --reprocess-behavior failed
```

The findings and most of the tests need only Python 3.11 or later, not Docker or Airflow. These commands are for a Mac or Linux. On Windows, use `py -m venv .venv` and `.venv\Scripts\activate` instead.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
python scripts/export_findings_and_charts.py
```

## How it's checked

- **The failure test above** also damages a healthy day in the database and reruns it. All 55 rows came back the same, apart from the time they were written.
- **Every one of the nine checks has bad data to catch**, so none can be switched off unnoticed.
- **All 90 daily summaries are worked out again** from the source files, with separate code.
- **This page's figures** are compared with the saved results.

## What it can't show

- **What's happening now.** It stops at 30 November. A live daily run would need the weather loaded later, because Met Éireann's station files arrive weeks late. On 22 December they still stopped at 30 November.
- **About a quarter of demand isn't explained** by the fuels and imports reported, and the source doesn't say what it is.
- **What was really burned as "coal" and "peat".** Those are the source's labels. Moneypoint [stopped burning coal](https://esb.ie/news---insights/press-releases/article/2025/06/20/after-40-years--esb-announces-that-coal-generation-has-ended-at-moneypoint-power-station) in June 2025, and the last peat station [moved to biomass](https://www.eolasmagazine.ie/bord-na-mona-completes-its-brown-to-green/) in December 2023.
- **Exact carbon.** My estimate is 216 g of CO2 per kWh, on assumed factors. If the peat is really biomass counted as zero, it's 194.

The tables, limits and assumptions are in [docs/notes.md](docs/notes.md).

## Data and licences

- **Electricity:** ENTSO-E data through [Energy-Charts](https://api.energy-charts.info/) (Fraunhofer ISE), under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Weather:** Copyright Met Éireann. Source: [met.ie](https://www.met.ie), under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Met Éireann does not accept any liability whatsoever for any error or omission in the data, their availability, or for any loss or damage arising from their use. The data has been changed: cut to 90 days and six stations, with columns renamed, wind also given in metres per second, and average temperature and heating need added.
- **Code:** [MIT](LICENSE).
