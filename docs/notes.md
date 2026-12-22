# Notes: the detail behind the README

The figures come from [findings.json](../artifacts/findings.json) and [docker_test.json](../artifacts/docker_test.json), which code in this repo writes, and from [live_check.json](../artifacts/live_check.json), which records a one-off check on 22 December 2026. They cover 2 September to 30 November 2026. Rounded figures may not add up exactly.

## Where demand was met

Over the 4,162 half-hours with demand, trade and a fuel breakdown:

| | GWh | Share of demand |
|---|---:|---:|
| Generation reported by fuel | 5,664 | 64% |
| Net imports | 1,091 | 12% |
| Used for pumping | -117 | -1% |
| Unexplained | 2,190 | 25% |
| **Demand** | **8,829** | **100%** |

- **Unexplained is what's left over:** demand, plus the electricity used for pumping, less the fuels and net imports reported. The source doesn't say what it is. It has no solar series, so some of it may be solar.
- **Net imports are the source's cross-border trading series:** scheduled trade, not measured flows. So the sum isn't exact. In nine half-hours the unexplained part comes out below zero, and the lowest is -499 MW on 26 October.
- **Coal is blank in September.** Of these 4,162 half-hours, 2,804 report every fuel, and 1,358 have coal blank and counted as zero.
- **Trade is missing for part of two days.** On 24 October only 28 of the 48 half-hours have it, and on 23 October 44. The daily table records that number. Its net imports add up only what arrived, and stay blank if nothing did. No figure on this page uses a half-hour without trade as if it were zero.

## Windy and calm days

| Average MW | 17 windy days | 23 calm days | Change |
|---|---:|---:|---:|
| Wind | 2,365 | 490 | -1,874 |
| Gas | 539 | 1,188 | +649 |
| Net imports | 222 | 822 | +600 |
| Unexplained | 781 | 1,343 | +562 |
| Other fuels | 278 | 518 | +241 |
| Used for pumping | -50 | -56 | -7 |
| **Demand** | **4,135** | **4,306** | **+171** |

On a windy day the four Atlantic weather stations averaged 15 knots or more. On a calm one they averaged under 9. The other 50 days fall in between. The averages use the same half-hours as the table above.

## Month by month

| 2026 | Days | Average demand | Average temperature | Atlantic wind | Wind's share of reported generation | Estimated carbon |
|---|---:|---:|---:|---:|---:|---:|
| September, from the 2nd | 29 | 3,958 MW | 15.1 °C | 12.6 knots | 60% | 191 g/kWh |
| October | 31 | 4,170 MW | 11.6 °C | 13.0 knots | 59% | 189 g/kWh |
| November | 30 | 4,578 MW | 8.0 °C | 9.6 knots | 45% | 261 g/kWh |

Colder days used more electricity (r = 0.72 between the need for heating and demand).

## Carbon is a rough estimate

The average is 216 g of CO2 per kWh, for the electricity reported by fuel. It multiplies each fuel by an assumed factor: gas 400, oil 730, coal 920, peat 1,060, other 450, wind and hydro 0. These are round working figures, not published Irish ones. Imports and lifecycle emissions are left out.

The answer moves a lot with the assumptions:

| If | The average would be |
|---|---:|
| the electricity labelled peat is really biomass, counted as zero | 194 |
| the unexplained quarter of demand were carbon-free | 157 |
| it were all gas | 268 |
| it were all oil | 360 |

- **It's weighted by output.** A plain average of the half-hours gives 235, because windy half-hours produce more electricity and less carbon.
- **SEAI has two official figures for 2025:** [178.5 g per kWh](https://www.seai.ie/data-and-insights/seai-statistics/conversion-factors) of electricity supplied, and 197.9 per kWh consumed, after losses. They're worked out differently from mine: imports count as electricity, but the carbon from making them doesn't.
- **Wind's share and carbon move together (r = -0.99), but that's mostly arithmetic.** Both come from the same fuel mix.

## Coal and peat are the source's labels

The source labels 17.5 GWh as coal and 118 GWh as peat in these 90 days. That isn't proof of what was burned. Moneypoint [stopped burning coal](https://esb.ie/news---insights/press-releases/article/2025/06/20/after-40-years--esb-announces-that-coal-generation-has-ended-at-moneypoint-power-station) in June 2025, and the last electricity from peat was made at Edenderry [in December 2023](https://www.eolasmagazine.ie/bord-na-mona-completes-its-brown-to-green/), before it moved to biomass. I couldn't confirm what is behind the labels.

Coal isn't reported at all in September. From midnight on 1 October in Ireland, which is 23:00 UTC the evening before, the source writes a zero when none ran. So the blanks before then count as zero, and a coal figure missing after it stops the day, as it would for any other fuel.

## Odd things in the source files

- Met Éireann's files open with 44 lines of notes. The header after them uses the column name `ind` six times, so a simple reader keeps only the last one. There's a [small sample](../tests/data/met_eireann_dly532_sample.csv) in the tests.
- 102 half-hours have no generation, 84 have no demand and 52 have neither. They stay blank. Averages use the half-hours that reported, and totals are never scaled up.

## The nine checks

| Check | A day fails if |
|---|---|
| All 48 half-hours | one is missing, repeated or out of order |
| Enough readings | fewer than 30 half-hours have demand, or generation |
| Enough weather stations | fewer than 5 of the 6 report wind |
| Demand | a reading is outside 1,500 to 8,000 MW |
| Supply | a fuel is below zero or over its limit, every fuel reads zero at once, or pumping or trade is over its limit |
| Shares and carbon | a share is impossible, or carbon is above 800 g per kWh |
| Weather | wind is above 100 knots, or a temperature is outside -25 to 40 °C |
| Right day and stations | a row belongs to another day or an unknown station |
| Every fuel | a half-hour has some of its fuel figures but not all |

A half-hour with no fuel figures at all is allowed, up to 18 in a day. That's the limit in the second check.

### Where the limits come from

| Fuel | Highest in the 90 days | Installed in Ireland | Limit |
|---|---:|---:|---:|
| Gas | 1,949 MW | 4,260 MW | 4,300 MW |
| Oil | 470 MW | 1,270 MW | 1,300 MW |
| Coal | 262 MW | 860 MW | 900 MW |
| Other fuels | 215 MW | 650 MW | 700 MW |
| Peat | 206 MW | 250 MW | 300 MW |
| River hydro | 103 MW | 220 MW | 300 MW |
| Pumped storage | 294 MW | 290 MW | 400 MW |
| Wind | 3,593 MW | over 5,000 MW | 6,000 MW |

- **Most are what's installed, rounded up to the next 100 MW.** The installed figures are [Energy-Charts' own list for 2026](../artifacts/installed_power.json), saved here.
- **Two are my choice.** Pumped storage already runs at its installed figure, so it gets a bit more room. For wind the list says 1,920 MW, which must be out of date, because wind reached 3,593 MW in this data. RTÉ reports [more than 5,000 MW](https://www.rte.ie/news/business/2026/0204/1556685-wind-energy-ireland-annual-report/).
- **Every other limit is my choice too,** set wider than anything in the 90 days: 400 MW for pumping, 2,000 MW of trade in either direction, and the figures in the table of checks. The highest carbon figure in any half-hour was 544 g per kWh.
- **They catch big errors, not small ones.** Gas of 300 MW recorded as 3,000 MW would still pass.

## Airflow

- **Dates.** Each run covers one UTC day and is due once that day is over. Airflow names a run after the time it was due, so the run for 14 November is called `backfill__2026-11-15T00:00:00+00:00`.
- **Retries.** Extract gets three, load and summarise two, and check one, which covers a file or database glitch. Bad data fails both times.
- **Alerts.** Any step that runs out of retries raises one, not just the check.
- **One backfill at a time.** Airflow refuses a second one until it has marked the first as complete. That can take 30 seconds after the last day finishes.
- **Times.** They're measured by Airflow's own clock, from when the backfill was created to when its last day ended. The test waits longer, until Airflow marks it complete.
- **One machine.** The steps pass each other a file path, which only works because every step runs in one container, the scheduler's.

## Reading the sources live

Set `IRISH_GRID_SOURCE=live` in `.env`. It's meant for a few days at a time, because each day downloads all six weather files in full, about 16 MB. I ran it once, for 15 October 2026: the day passed all nine checks and every value matched the saved copy.

`python scripts/save_source_data.py` fetches the whole 90 days again, with one request for the grid and six for the weather.
