# Skopje Air Quality Lakehouse

[![tests](https://github.com/gogzo/skopje-air-quality/actions/workflows/tests.yml/badge.svg)](https://github.com/gogzo/skopje-air-quality/actions/workflows/tests.yml)

Skopje is known for its winter smog. This project collects readings from about 60 public sensors every day, cleans them, and answers three questions: **when** is the air worst, **where** is it worst, and **what clears it**?

Built with Python, PySpark, Databricks, Delta Lake and GitHub Actions.

![Dashboard](docs/dashboard.png)

## What I found

Based on 11 to 24 December 2026, about 300,000 readings:

- **Smog stays in the valley when there is no wind.** On 18 December (average wind 1.9 km/h), typical PM10 was about 108 µg/m³ in the valley and 46 above 300 m. On the two windiest days, height made almost no difference.
- **Wind has the strongest link with clean air.** Daily PM10 and average wind had a rank correlation of -0.80. Rain was at -0.61 and temperature at -0.53.
- **Evenings are the worst.** PM10 peaked around 21:00 at about 51 µg/m³, more than twice the early afternoon level of about 23.
- **Higher up is usually cleaner.** In polluted hours, sensors above 300 m measured 0.44 times the city level, compared with 1.06 in the valley.

These are links, not proof of cause. The period is two weeks, only 8 sensors are above 300 m, and wind, rain and temperature often change together. Two days did not fit the valley pattern: 11 December was calm but equally polluted everywhere, and 15 December was windy with a clear difference.

## How it works

```mermaid
flowchart LR
    A[pulse.eco API] --> C[Python ingestion<br>GitHub Actions, daily]
    B[Open-Meteo API] --> C
    C --> D[Volume<br>raw JSON files]
    D --> E[Bronze<br>Auto Loader]
    E --> F[Silver<br>cleaned, MERGE]
    F --> G[Quality checks<br>health, neighbours]
    G --> H[Gold<br>daily, hourly, zones]
    H --> I[Dashboard]
    F --> Q[Quarantine]
```

| Layer | What happens |
|---|---|
| **Ingestion** | One file per pollutant and hour, saved exactly as received. Includes retries, backfill and safe reruns. |
| **Bronze** | Auto Loader reads only new or changed files. Append-only, so duplicates are allowed here. |
| **Silver** | Removes duplicates, sets data types, and sends invalid rows to quarantine. Updated with MERGE. |
| **Checks** | Flags spikes, scores each sensor's health per day, and compares sensors with others within 2 km. |
| **Sensor history** | Keeps every version of a sensor's location and status, with the dates when it was valid (SCD type 2). |
| **Gold** | Small tables that answer the questions above and feed the dashboard. |

All nine notebooks run as one Databricks Job, defined in code and deployed with Databricks Asset Bundles.

![Pipeline](docs/pipeline.png)

## Decisions

- **Bronze keeps everything.** If a cleaning rule is wrong, silver can be rebuilt without calling the API again.
- **Loading the same data twice is harmless.** The scheduled run always fetches from two days back, so one failed day repairs itself. After reloading files, bronze had 475,830 rows and silver had 305,721, with no duplicates.
- **Simple rules in silver, context rules after it.** A spike can only be judged next to the previous reading, which may not be in the newest batch. Those checks run on the full table instead.
- **Suspicious is not the same as wrong.** Impossible values go to quarantine. Unusual ones are flagged and kept, because they may be real pollution.
- **Sensor details are never overwritten.** If a sensor moves, both locations stay in the table, so old readings can still be explained. The history starts on 25 December 2026, when the daily snapshots began.
- **Tuning only where it pays off.** On a 31 million row test table, clustering cut the data read by about 26 times, and a broadcast join took 1.8 s instead of 9.0 s. The real table is too small to need either. See [performance experiments](docs/performance.md).
- **Databricks is more than this data needs.** One machine could handle this volume. I used it to learn the patterns that matter when the data is bigger.

## What went wrong, and what I learned

- **A "broken" Skopje sensor was in Belgium.** One sensor kept sending zeros on heavily polluted days, so I treated it as faulty. Checking its coordinates showed it was near Ypres. Readings from outside the city now go to quarantine.
- **"Faulty" sensors that were just higher up.** A few sensors read far below the city. Before removing them I checked their height, and they were all on higher ground. That became one of the main findings.
- **A midnight peak that was not real.** With five days of data, pollution seemed to jump at midnight. It came from the air getting cleaner during that week, and it disappeared with two weeks of data.
- **I reset a checkpoint by accident** and loaded everything twice. The table history showed what had happened, and the MERGE step kept the duplicates out of silver.

## Known limits

- One sensor at 395 m reads far lower than its height can explain. The cause is unknown.
- A sensor with three bad days is excluded for good, even if it gets repaired. A rolling window would be better.
- There is one environment. A separate development catalog would make changes safer to test.
- Bronze grows with every reload and is never cleaned up.
- The sensors are run by the public, so single values should be read with care.

## Project structure

```
ingest/       scripts that fetch pollution, weather, sensor heights and sensor details
src/          the pipeline notebooks, cleaning.py and history.py (tested logic)
tests/        tests for the cleaning rules and sensor history, run on every push
resources/    the Databricks Job
dashboards/   the dashboard, ready to import
explore/      first look at the data
docs/         screenshots and performance experiments
```

## Run it yourself

You need [uv](https://docs.astral.sh/uv/), the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) and a Databricks workspace.

1. Create a catalog called `airquality` with the schemas `raw`, `bronze`, `silver` and `gold`.
2. In `raw`, create the volumes `landing`, `weather`, `elevation`, `sensors` and `checkpoints`.
3. Set your workspace address in `databricks.yml`, then run:

```bash
uv run ingest/ingester.py --since 2026-12-11
uv run ingest/weather.py
uv run ingest/elevation.py
uv run ingest/sensors.py

databricks fs cp -r data/landing dbfs:/Volumes/airquality/raw/landing --overwrite
databricks fs cp -r data/weather dbfs:/Volumes/airquality/raw/weather --overwrite
databricks fs cp -r data/elevation dbfs:/Volumes/airquality/raw/elevation --overwrite
databricks fs cp -r data/sensors dbfs:/Volumes/airquality/raw/sensors --overwrite

databricks bundle deploy
databricks bundle run air_quality_pipeline
```

## Data

Pollution data from [pulse.eco](https://pulse.eco), weather and elevation from [Open-Meteo](https://open-meteo.com).
