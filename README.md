# F1 Strategy Lab

Big Data final project (APPS UCU, 2026). Team: Anastasiia Yablunovska, Anastasia Liubenchuk, Tetiana Moroz,
Daryna Nychyporuk.

Formula 1 races are often decided by strategy: when to pit, which compound to run and how quickly tyres lose
performance. The project uses public timing and telemetry data (2018–2026) to explain where drivers gain and lose
time, and to recommend a near-optimal pit-stop strategy for a race.

```
FastF1 / TracingInsights ─┐                               ┌─ lap_features, stints, strategies ─┐   ┌─ tyre degradation fits ─┐
Jolpica-F1 (Ergast)      ─┼─► landing ─► bronze ─► silver ─┼─ pit stops, SC rates, weather     ─┼─► ├─ lap-time GBT (Spark ML) ├─► web app
OpenF1 (2023+)           ─┘   (raw files)  (Delta)  (clean) └─ telemetry segments, track maps   ─┘   ├─ Monte Carlo strategies  │
                                                                                                    └─ 2026 natural experiment ┘
            one scheduled workflow (Databricks Workflows / local runner), PySpark for heavy processing
```

## Quick start (local)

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
pytest                                                     # unit tests
```

The pipeline writes `reports/REPORT.md` with figures: data volumes, quality checks, lap cleaning, degradation
curves, pit loss, safety-car risk, model metrics, strategy results and the 2026 analysis.

## Data sources

| Source | Used for | Access |
|---|---|---|
| **FastF1** (F1 live timing) | laps, sectors, tyres, pit in/out, weather, race control, car + position telemetry, schedule | since 2026 F1's timing backend needs an F1 account. Set `F1_USERNAME` / `F1_PASSWORD` to use it. |
| **TracingInsights** archives | the same FastF1 data pre-extracted for 2018–2026 (laps + per-lap telemetry JSON) | public GitHub, no auth. **Default timing source** and automatic fallback. |
| **Jolpica-F1** (Ergast successor) | official results, qualifying, sprint, pit-stop durations, circuits, drivers, constructors | public API, rate limited (handled) |
| **OpenF1** | stints, pit stops (stationary time), weather, race control, 2023+ | public API, rate limited (handled) |

`timing.source: auto` uses FastF1 when F1 credentials are present and TracingInsights otherwise. Both producers
write the same *landing contract* (column-oriented JSON per session, one JSON per lap for telemetry), so
everything downstream is independent of the source. Ingestion is incremental: a session is only fetched once it
has finished (plus `availability_delay_hours`), sessions with a `_SUCCESS` marker are skipped, and every request is
retried with exponential backoff and `Retry-After` handling.

## Lakehouse layout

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

### Cleaning (silver)
* **Invalid laps** are flagged, not deleted (`invalid_reason`): in-laps, out-laps, race lap 1, safety car,
  VSC, red flag, deleted laps (track limits), laps FastF1 marks inaccurate, and outliers slower than 107 % of the
  driver's median lap. `is_clean` laps feed the models.
* **Compounds**: 2018 named compounds (HYPERSOFT…SUPERHARD) are mapped to SOFT/MEDIUM/HARD by relative softness
  within each event, matching the labelling used from 2019 on.
* **Fuel correction**: linear burn from the start load (105 kg in 2018, 110 kg 2019–2025, about 70 kg in 2026),
  using 0.03 s per kg. The lap-time model learns the fuel effect independently as a cross-check; see the report.
* **Telemetry**: channel range checks; GPS outliers (zero fixes, jumps the car could not have made) are removed;
  missing samples are interpolated; each lap is resampled onto a common 10 m grid scaled to the circuit's reference
  lap length, so any two laps can be compared point by point. Laps with distance coverage outside ±3 % are flagged.

### Data quality
`quality` runs after gold and appends to `ops.dq_results`. It checks key uniqueness, completeness, value ranges and
layer row counts, and reconciles sources: laps completed against Jolpica results, pit-stop counts against Jolpica,
and stint compounds against OpenF1. Failed `error` checks fail the workflow.

## Models

* **Tyre degradation**: for clean green-flag race laps, fuel-corrected lap time relative to the driver's median
  is fitted per compound as `a + b·age + c·age²` (robust, trimmed least squares). Fits exist per race, per circuit
  and era, and per era; the simulator falls back through these levels in that order.
* **Lap-time model**: Spark ML gradient-boosted trees predicting lap time relative to the race median from
  compound, tyre age, fuel, race progress, weather, qualifying gap, circuit and era. The split is by time: train on
  the earlier seasons, test on the latest stable-era season, and report transfer to the 2026 rules separately.
  Results are compared with two baselines. MLflow logging is used when available.
* **Strategy simulator** (`f1lab/strategy/simulator.py`): exhaustive search over compound sequences (at least two
  dry compounds, up to three stops) and pit laps, then Monte Carlo on the best candidates. Simulated races include
  random safety cars and VSCs with circuit-specific rates (empirical-Bayes shrunk), cheaper pit stops under
  neutralisation, and cars that pit early when a planned stop is near. The output is the plan with the lowest
  expected time plus a pit window: the laps that keep the plan within 3 s of the optimum.
* **Race review**: every driver's executed strategy is replayed and compared with the recommendation, both in
  expectation and with hindsight of the race's real safety-car laps.
* **2026 regulations as a natural experiment**: difference-in-differences per circuit. The 2025→2026 change is
  compared with the same circuit's year-over-year change under stable rules (2022→2025), with bootstrap CIs over
  circuits. Metrics: pole lap, top-10 qualifying, race pace, top speeds, degradation, pit stops, position changes
  and safety cars. The 2022 rule change goes through the same design as a reference. Telemetry speed profiles
  show where on the lap the time changed.

## Web application (`app/`)

Streamlit, multipage. It reads the gold, ml and analysis Delta tables directly with delta-rs, or through a
Databricks SQL warehouse when deployed as a Databricks App.

| Page | |
|---|---|
| Driver Duel | two laps on one distance grid; track map coloured by the faster driver per mini-sector; speed, throttle and brake traces; running gap |
| Tyre Degradation | observations and fitted curves by compound, for one race, one circuit across seasons, or per era |
| Strategy Simulator | live Monte Carlo; adjust pit loss, safety-car chance, tyre wear, compounds and stop count |
| Race Review | actual stints against the model plan, cost of each driver's strategy |
| 2026 Regulations | DiD forest plot, event study, telemetry speed profiles |
| Data Quality | latest checks, history, lap-cleaning breakdown |

## Orchestration

* **Databricks Workflows**: `databricks.yml` + `resources/f1lab_pipeline.job.yml` define one job with 15 tasks
  (ingestion tasks in parallel, then bronze → silver → gold → quality / models → strategy / analysis → report).
  It runs every Monday at 06:00 UTC, after the race weekend, with retries on ingestion. The
  `conf/databricks.yml` profile stores tables in Unity Catalog (`f1lab.<layer>.<table>`) and raw files in a
  volume. The web app is deployed as a Databricks App (`resources/f1lab_app.app.yml`, `app.yaml`).
  The job runs on serverless compute, so it also works on Databricks Free Edition (at most 4 tasks run at
  once; the Free Edition limit is 5). Caching is skipped automatically where serverless does not support it.
  If `CREATE CATALOG` is not allowed, use the built-in `workspace` catalog: deploy with
  `--var catalog=workspace`, pass `--catalog workspace` to the CLI, and set `F1LAB_CATALOG` in `app.yaml`.
  ```bash
  databricks bundle deploy -t dev --var warehouse_id=<SQL warehouse id>
  ```
  ```bash
  databricks bundle run f1lab_pipeline -t dev
  ```
* **Locally**: `python -m f1lab run` runs the same task functions in DAG order. `scripts/run_weekly.sh` is the
  cron/launchd entry point (`0 6 * * MON`).

## Project structure

```
conf/                 pipeline.yml (production scope), local.yml (laptop subset), databricks.yml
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
tests/                unit tests (cleaning, alignment, fits, simulator, DiD)
```

### Team responsibilities (from the proposal)
| Member | Code |
|---|---|
| Anastasiia Yablunovska | `ingest/`, `storage.py`, `bronze.py`, `pipeline.py`, Databricks bundle |
| Anastasia Liubenchuk | `silver/`, `quality.py`, `gold.py` |
| Tetiana Moroz | `analysis/`, `models/` |
| Daryna Nychyporuk | `strategy/`, `app/` |

## Assumptions and limitations
* The fuel effect (0.03 s/kg) and the 2026 start fuel (about 70 kg) are modelling assumptions; both are in `conf/`.
* All cars are assumed to start each stint on fresh tyres, and traffic and track position are not modelled. The
  simulator optimises a single car's race time.
* Wet races (more than 15 % of laps on intermediates or wets) get no strategy recommendation.
* Circuit layout changes between seasons are not modelled, so the DiD treats a circuit id as the same track.
