# F1 Strategy Lab

Big Data final project (APPS UCU, 2026), Track 1: Data Engineering, Analytics & ML.
Team: Anastasiia Yablunovska, Anastasia Liubenchuk, Tetiana Moroz, Daryna Nychyporuk.

**Presentation:** [F1 Strategy Lab (Canva)]([https://canva.link/fpevh68jvkh0yaj](https://canva.link/ezg4g5cwjlw6gzt))

**DEMO link:** [link](https://f1-strategy-lab-7474650486058939.aws.databricksapps.com)
## 1. Problem

Formula 1 races are often decided by strategy: when to pit, which tyre compound to run and how quickly tyres lose
performance. Teams make these decisions with private data, while fans and analysts only see the result.

F1 Strategy Lab uses public timing and telemetry data (2018–2026) to explain where drivers gain and lose time, and to
recommend a near-optimal pit-stop strategy for a race. The result is a lakehouse pipeline on Databricks, tyre and
lap-time models, a Monte Carlo strategy simulator and a web application built on top of them.

```
FastF1 / TracingInsights ─┐                               ┌─ lap_features, stints, strategies ─┐   ┌─ tyre degradation fits ─┐
Jolpica-F1 (Ergast)      ─┼─► landing ─► bronze ─► silver ─┼─ pit stops, SC rates, weather     ─┼─► ├─ lap-time GBT (Spark ML) ├─► web app
OpenF1 (2023+)           ─┘   (raw files)  (Delta)  (clean) └─ telemetry segments, track maps   ─┘   ├─ Monte Carlo strategies  │
                                                                                                    └─ 2026 natural experiment ┘
            one scheduled workflow (Databricks Workflows / local runner), PySpark for heavy processing
```

## 2. Data sources

| Source | Used for | Access |
|---|---|---|
| **FastF1** (F1 live timing) | laps, sectors, tyres, pit in/out, weather, race control, car + position telemetry, schedule | since October 2026 F1's data API needs an F1TV Access (or higher) account. Set `F1_USERNAME` / `F1_PASSWORD` to use it. |
| **TracingInsights** archives | the same FastF1 data pre-extracted for 2018–2026 (laps + per-lap telemetry JSON) | public GitHub, no auth. **Default timing source** and automatic fallback. |
| **Jolpica-F1** (Ergast successor) | official results, qualifying, sprint, pit-stop durations, circuits, drivers, constructors | public API, rate limited (handled) |
| **OpenF1** | stints, pit stops (stationary time), weather, race control, 2023+ | public API, rate limited (handled) |

`timing.source: auto` uses FastF1 when F1 credentials are present and TracingInsights otherwise. Both producers
write the same *landing contract* (column-oriented JSON per session, one JSON per lap for telemetry), so
everything downstream is independent of the source. Ingestion is incremental: a session is only fetched once it
has finished (plus `availability_delay_hours`), sessions with a `_SUCCESS` marker are skipped, and every request is
retried with exponential backoff and `Retry-After` handling.

### Data actually processed

The latest generated report ([`reports/REPORT.md`](reports/REPORT.md), profile `local`) covers:

| | |
|---|---|
| Seasons | 2018–2026, 196 events |
| Sessions | race, qualifying, sprint and sprint qualifying (446 sessions) |
| Laps (`bronze.laps`) | 295,223 |
| Telemetry (`bronze.telemetry`) | 4,618,750 samples, qualifying and race of selected weekends in 2025–2026 |
| Telemetry after cleaning (`silver.telemetry`) | 3,124,809 points on a 10 m grid |
| Pit stops (`silver.pit_events`) | 8,549 |
| Official results / pit stops (Jolpica) | 3,964 / 6,878 |
| Stints (OpenF1) | 18,999 |

Sessions per season: 2018 – 42, 2019 – 42, 2020 – 34, 2021 – 47, 2022 – 47, 2023 – 56, 2024 – 60, 2025 – 60,
2026 – 58.

## 3. Architecture

### Lakehouse layout

Delta tables are partitioned by `season` / `round`. Each layer is written with dynamic partition overwrite, so
re-runs are idempotent. Only rounds whose upstream changed are reprocessed, tracked in `ops.processing_log`.

| Layer | Tables |
|---|---|
| landing | raw files exactly as delivered: `timing/`, `telemetry/`, `jolpica/`, `openf1/`, `calendar/` |
| **bronze** | `laps`, `telemetry` (~2M rows per weekend), `weather`, `race_control`, `track_status`, `sessions`, `drivers`, `corners`, `calendar`, `jolpica_*`, `openf1_*` |
| **silver** | `laps` (validity flags, normalised compound, fuel load + fuel-corrected time), `telemetry` (cleaned, aligned to a 10 m distance grid), `track_status`, `race_control`, `weather`, `pit_events`, `events`, `results` |
| **gold** | `lap_features`, `stints`, `race_strategies`, `pit_stops`, `circuit_pit_loss`, `safety_car_events`, `circuit_sc_rates`, `driver_session_summary`, `session_weather`, `lap_segments`, `track_layout`, `track_corners`, `telemetry_lap_index`, `events` |
| **ml** | `tyre_deg_fits/curves/points`, `laptime_metrics/feature_importance/predictions/partial_dependence`, `strategy_params`, `strategy_recommendations`, `race_review` |
| **analysis** | `reg_metrics`, `reg_yoy`, `reg_did`, `reg_speed_profile`, `reg_segment_delta` |
| ops | `processing_log`, `pipeline_state`, `dq_results` |

### Orchestration on Databricks

`databricks.yml` and `resources/f1lab_pipeline.job.yml` define one Databricks Workflows job with 15 tasks:
ingestion tasks run in parallel, then bronze → silver → gold → quality / models → strategy / analysis → report.
The job is scheduled for every Monday at 06:00 UTC, after the race weekend, with retries on ingestion. Tables are
stored in Unity Catalog (`<catalog>.<layer>.<table>`) and raw files in a volume.

The job runs on serverless compute, so it also works on Databricks Free Edition (at most 4 tasks run at once; the
Free Edition limit is 5). Caching is skipped automatically where serverless does not support it. The project was run
in Databricks Free Edition (serverless, Unity Catalog `f1lab`) with the `databricks_demo` profile: all laps for
2018–2026 and telemetry for 4 Grand Prix in 2025–2026. The first full load, run from a notebook, took 62.7 min.

![Databricks job run](docs/images/databricks_job_run.png)

Job run 859058735894551 of 9 December 2026 (manual launch): all 15 tasks succeeded in 14 min 12 s; 260 queries, 28,676,323 rows read,
254,289 rows written; lineage shows 33 upstream and 31 downstream tables.

Locally, `python -m f1lab run` runs the same task functions in DAG order, and `scripts/run_weekly.sh` is the
cron/launchd entry point (`0 6 * * MON`).

## 4. Data cleaning and quality

### Cleaning (silver)

* **Invalid laps** are flagged, not deleted (`invalid_reason`): in-laps, out-laps, race lap 1, safety car,
  VSC, red flag, deleted laps (track limits), laps FastF1 marks inaccurate, and outliers slower than 107 % of the
  driver's median lap. `is_clean` laps feed the models.
* **Compounds**: 2018 named compounds (HYPERSOFT…SUPERHARD) are mapped to SOFT/MEDIUM/HARD by relative softness
  within each event, matching the labelling used from 2019 on.
* **Fuel correction**: linear burn from the start load (105 kg in 2018, 110 kg 2019–2025, about 70 kg in 2026),
  using 0.03 s per kg.
* **Telemetry**: channel range checks; GPS outliers (zero fixes, jumps the car could not have made) are removed;
  missing samples are interpolated; each lap is resampled onto a common 10 m grid scaled to the circuit's reference
  lap length, so any two laps can be compared point by point. Laps with distance coverage outside ±3 % are flagged.

Race laps by cleaning outcome (a lap can have several reasons):

| reason | laps |
|---|---|
| clean | 179,817 |
| inaccurate | 31,172 |
| outlier | 26,987 |
| safety_car | 12,014 |
| in_lap | 7,159 |
| out_lap | 7,041 |
| vsc | 4,674 |
| first_lap | 3,949 |
| deleted | 2,179 |
| no_time | 526 |
| red_flag | 509 |

### Data quality checks

`quality` runs after gold and appends to `ops.dq_results`. A failed `error` check fails the workflow. All 15 checks
pass in the latest run:

| table | check | severity | value | threshold |
|---|---|---|---|---|
| bronze.laps | row_count | error | 295,223 | ≥ 1 |
| bronze.laps | duplicate_key_share | error | 0.0000 | ≤ 0.001 |
| silver.laps | race_clean_lap_share | warn | 0.8309 | ≥ 0.60 |
| silver.laps | race_compound_completeness | error | 0.9935 | ≥ 0.95 |
| silver.laps | clean_lap_time_out_of_range | error | 0 | ≤ 0 |
| silver.laps | fuel_correction_increases_time | error | 0 | ≤ 0 |
| silver.laps | races_with_laps_share | error | 1.0000 | ≥ 0.98 |
| gold.lap_features | row_count_matches_silver | error | 0 | = 0 |
| gold.stints | stint_compound_null_share | warn | 0.0038 | ≤ 0.02 |
| silver.telemetry | lap_coverage_ok_share | warn | 0.9291 | ≥ 0.85 |
| silver.telemetry | gps_null_share | warn | 0.0000 | ≤ 0.02 |
| silver.telemetry | speed_out_of_range | error | 0 | ≤ 0 |
| cross.timing_vs_jolpica | laps_completed_agreement | warn | 0.9785 | ≥ 0.95 |
| cross.pit_stops_vs_jolpica | pit_count_agreement | warn | 0.8900 | ≥ 0.85 |
| cross.stints_vs_openf1 | compound_agreement | warn | 0.9927 | ≥ 0.90 |

The three `cross.*` checks reconcile sources: laps completed against Jolpica results (within one lap), pit-stop
counts against Jolpica, and stint compounds against OpenF1.

## 5. Models and results

All numbers below come from [`reports/REPORT.md`](reports/REPORT.md), which the `report` task regenerates on every
run together with the figures in `reports/figures/`.

### Tyre degradation

For clean green-flag race laps, fuel-corrected lap time relative to the driver's median is fitted per compound as
`a + b·age + c·age²` (robust, trimmed least squares). Fits exist per race, per circuit and era, and per era (806
fits in total); the simulator falls back through these levels in that order.

![tyre degradation](reports/figures/tyre_degradation_by_era.png)

Average degradation per lap of tyre age (s/lap):

| era | SOFT | MEDIUM | HARD |
|---|---|---|---|
| 2018 | 0.027 | 0.019 | 0.025 |
| 2019–2021 | 0.024 | 0.029 | 0.033 |
| 2022–2025 | 0.064 | 0.047 | 0.044 |
| 2026 | 0.025 | 0.040 | 0.053 |

In the 2022–2025 era the soft tyre degrades clearly fastest. In 2018, 2019–2021 and 2026 the order of compounds is
not the expected one. These per-era fits pool all circuits of the era, so they do not compare compounds on the same
track; the per-race and per-circuit fits in `ml.tyre_deg_fits` are the ones the simulator uses first.

### Pit loss and safety-car risk

![pit loss](reports/figures/pit_loss_and_sc.png)

### Lap-time model

Spark ML gradient-boosted trees predict lap time relative to the race median from compound, tyre age, fuel, race
progress, weather, qualifying gap, circuit and era. The split is by time: train on the earlier seasons, test on 2025,
and report transfer to the 2026 rules separately.

| split | GBT MAE, s | best baseline MAE, s | GBT R² |
|---|---|---|---|
| train (2018–2024) | 0.547 | 1.101 | 0.722 |
| test (2025) | **0.728** | 1.006 | 0.375 |
| new regulations (2026) | **1.064** | 1.336 | 0.201 |

The baseline is a per-compound tyre-age curve. The model cuts the error by 28 % on 2025 and by 20 % on 2026. The most
important features are circuit (0.247), qualifying gap (0.182) and fuel load (0.164). The fuel effect the model
learned is 0.0193 s/kg, lower than the 0.03 s/kg assumed in the fuel correction.

### Strategy simulator

Exhaustive search over compound sequences (at least two dry compounds, up to three stops) and pit laps, then Monte
Carlo (2,000 simulated races) on the best candidates. Simulated races include random safety cars and VSCs with circuit-specific rates
(empirical-Bayes shrunk), cheaper pit stops under neutralisation, and cars that pit early when a planned stop is
near. The output is the plan with the lowest expected time plus a pit window: the laps that keep the plan within 3 s
of the optimum.

* Recommended number of stops over 178 dry races: one stop in 148, two in 28, three in 2.
* **Race review** replays every driver's actual strategy. Across 2,978 comparable driver-races, the actual compound
  sequence matched the recommendation in 8 % of cases and the number of stops in 53 %; the median expected cost of
  the actual plan against the recommendation is 10.6 s.
* The simulator optimises one car in clean air. It does not model traffic, undercuts or track position, which push
  teams towards extra stops, so it recommends fewer stops than teams make.

### 2026 regulations as a natural experiment

Difference-in-differences per circuit: the 2025→2026 change is compared with the same circuit's year-over-year
change under stable rules, with 95 % bootstrap confidence intervals over circuits. The 2022 rule change goes through
the same design as a reference.

| metric (2026, 21 circuits) | DiD estimate | 95 % CI | significant |
|---|---|---|---|
| pole lap time | +4.30 % | 0.61 … 7.38 % | yes |
| top-10 qualifying median | +4.42 % | 0.99 … 7.59 % | yes |
| race median lap | +3.04 % | 0.81 … 4.80 % | yes |
| pit stops per driver | +0.28 | −0.45 … 0.90 | no |
| position changes per driver | +0.35 | −1.77 … 2.61 | no |
| tyre degradation | +0.02 s/lap | −0.00 … 0.04 | no |
| race top speed | −4.35 km/h | −11.35 … 1.92 | no |
| safety cars | +0.19 | −0.59 … 0.97 | no |

Laps became about 3–4 % slower under the 2026 rules; the changes in pit stops, position changes, tyre degradation,
top speed and safety cars are not significant. Telemetry speed profiles show where the time is lost: at Monza and Suzuka most of it comes from fast
corners (1.39 s and 1.80 s); at Monza the straights also lose 1.38 s, while at Suzuka they do not.

![2026 DiD](reports/figures/regulation_2026_did.png)

![speed profiles](reports/figures/regulation_speed_profiles.png)

## 6. Web application (`app/`)

Streamlit, multipage. It reads the gold, ml and analysis Delta tables directly with delta-rs, or through a
Databricks SQL warehouse when deployed as a Databricks App (`resources/f1lab_app.app.yml`, `app.yaml`; see
[`docs/APP_DEPLOY.md`](docs/APP_DEPLOY.md)). The demo script is in [`docs/DEMO.md`](docs/DEMO.md).

| Page | |
|---|---|
| Driver Duel | two laps on one distance grid; track map coloured by the faster driver per mini-sector; speed, throttle and brake traces; running gap |
| Tyre Degradation | observations and fitted curves by compound, for one race, one circuit across seasons, or per era |
| Strategy Simulator | live Monte Carlo; adjust pit loss, safety-car chance, tyre wear, compounds and stop count |
| Race Review | actual stints against the model plan, cost of each driver's strategy |
| 2026 Regulations | DiD forest plot, event study, telemetry speed profiles |
| Data Quality | latest checks, history, lap-cleaning breakdown |

## 7. Differences from the proposal and limitations

**Scope compared with the proposal**

* **Main timing source.** The proposal named FastF1 as the main source. Since October 2026 F1's data API needs an
  F1TV Access subscription, so the pipeline uses the public TracingInsights archives (the same FastF1 data,
  pre-extracted) by default and switches to FastF1 when credentials are set.
* **Sessions.** Practice sessions (FP1–FP3) are supported by the code (`conf/pipeline.yml`) but were not loaded;
  the processed data covers race, qualifying, sprint and sprint qualifying.
* **Telemetry volume.** The proposal estimated 300–400 million telemetry rows for 2018–2026. To fit Databricks Free
  Edition quotas, telemetry was loaded only for selected 2025–2026 weekends (`conf/local.yml`,
  `conf/databricks_demo.yml`). Switching to
  the full scope is only a profile change.

**Modelling assumptions**

* The fuel effect (0.03 s/kg) and the 2026 start fuel (about 70 kg) are modelling assumptions; both are in `conf/`.
* All cars are assumed to start each stint on fresh tyres, and traffic and track position are not modelled. The
  simulator optimises a single car's race time.
* Wet races (more than 15 % of laps on intermediates or wets) get no strategy recommendation.
* Circuit layout changes between seasons are not modelled, so the DiD treats a circuit id as the same track.

## 8. Team

| Member | Responsibilities | Code |
|---|---|---|
| Anastasiia Yablunovska | data ingestion, storage, pipeline automation and orchestration | `ingest/`, `storage.py`, `bronze.py`, `pipeline.py`, Databricks bundle |
| Anastasia Liubenchuk | data cleaning and quality checks, invalid-lap filtering, telemetry alignment, curated tables | `silver/`, `quality.py`, `gold.py` |
| Tetiana Moroz | EDA and visualisations, tyre degradation and lap-time models, 2026 analysis | `analysis/`, `models/` |
| Daryna Nychyporuk | strategy simulator, web application, demo | `strategy/`, `app/` |

## 9. Use of AI tools

**What we used AI for**

* Implementation: a minor part of the code, mainly help with fixing errors.
* Review: checking the project against the course requirements.
* Documentation: Claude (Anthropic) drafted the text of this README from the pipeline's generated report
  (`reports/REPORT.md`), the code and the Databricks job run, and cross-checked its numbers against them. The team
  treated this as a draft: every number was compared with `reports/REPORT.md` and the Databricks run.

**What the team did**

* Chose the topic and wrote the proposal: questions, data sources and scope.
* Made the design decisions: the medallion layers, incremental processing, which models to build and how to
  evaluate them.
* Implementation: the main part of the code.
* Debugging on Databricks: diagnosing serverless-specific failures of the workflow job. Two examples: a task
  marked as failed after `sys.exit(0)`, and Python UDF workers that could not import the `f1lab` package.
* Ran the pipeline in Databricks, created and repaired the workflow job, and deployed the app.
* Reviewed the generated code, results and texts, and decided what to keep, change or drop.
* Presentation
* Prepared and delivered the presentation and the live demo. Individual responsibilities are listed in
  section 8.

## 10. How to run

### Locally

Requirements: Python 3.10–3.13, Java 17 or 21 (for Spark). Python 3.12 has been tested.

```bash
uv venv --python 3.12 .venv && source .venv/bin/activate
```

```bash
uv pip install -e ".[app,reports,dev]"
```

Run the whole pipeline. The `local` profile loads lap data for every 2018–2026 session and telemetry for a few
weekends. The first run takes about 30 minutes, mostly downloading; later runs are incremental.

```bash
python -m f1lab run --profile local
```

Open the web app:

```bash
streamlit run app/Home.py
```

Other useful commands:

```bash
python -m f1lab list                                       # the task DAG
python -m f1lab run --profile local --from silver_laps     # one task and everything downstream
python -m f1lab run --profile local --tasks strategy       # a single task
python -m f1lab run --profile local --full                 # recompute all partitions
python -m f1lab run --profile local --seasons 2025,2026 --events "Italian Grand Prix"
pytest                                                     # unit tests (24)
```

### On Databricks

If `CREATE CATALOG` is not allowed (Free Edition), use the built-in `workspace` catalog: deploy with
`--var catalog=workspace`, pass `--catalog workspace` to the CLI, and set `F1LAB_CATALOG` in `app.yaml`.

```bash
databricks bundle deploy -t dev --var warehouse_id=<SQL warehouse id>
```

```bash
databricks bundle run f1lab_pipeline -t dev
```

Without the CLI, the same job can be created from a notebook with the Jobs API (as done for the demo run).

## 11. Project structure

```
conf/                 pipeline.yml (production scope), local.yml (laptop subset), databricks.yml,
                      databricks_demo.yml (Free Edition subset)
src/f1lab/
  ingest/             calendar, timing+telemetry (FastF1 / TracingInsights), jolpica, openf1
  bronze.py           landing -> bronze (parallel JSON parsing with mapInPandas)
  silver/             laps.py (cleaning, flags, fuel), telemetry.py (GPS cleaning, distance alignment)
  gold.py             curated tables
  quality.py          data quality + cross-source checks
  models/             tyre_deg.py, laptime.py (Spark ML)
  strategy/           simulator.py (numpy), batch.py (distributed per race)
  analysis/           regulation_2026.py, eda.py (report)
  pipeline.py         task DAG + CLI
app/                  Streamlit app (Home.py + pages/)
jobs/run_task.py      Databricks task entry point
resources/            Databricks job + app definitions
docs/                 app deployment guide, demo script, images
reports/              generated REPORT.md and figures
tests/                unit tests (cleaning, alignment, fits, simulator, DiD, Spark helpers)
```
