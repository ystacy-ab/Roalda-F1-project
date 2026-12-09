# F1 Strategy Lab: Data Product Guide

## 1. Who it is for

| User | Question the app answers |
|---|---|
| F1 fans and journalists | Why did a driver win or lose time: where on the lap, and was the pit strategy right? |
| Fantasy / strategy-game players and analysts | How fast does each tyre wear at this circuit, and what is the best plan for the next race? |
| Students of racing data | How did the 2026 rule change affect lap times, and how reliable is the underlying data? |

The app is read-only and needs no F1 account: everything it shows comes from the pipeline's Delta tables.

## 2. Running it

**Locally** (after `python -m f1lab run --profile local` has filled `data/lake/`):

```bash
pip install -e ".[app]"
streamlit run app/Home.py
```

The app reads the Delta tables directly with delta-rs; no Spark is needed. `F1LAB_LAKE_ROOT` points it to another
lake directory.

**On Databricks Apps.** The app reads Unity Catalog tables through a SQL warehouse:

1. Create a serverless SQL warehouse (2X-Small is enough, auto-stop 10 min).
2. In *Compute → Apps*, create an app from the project folder in the workspace. `app.yaml` starts Streamlit and
   passes the warehouse as `DATABRICKS_WAREHOUSE_ID`; `F1LAB_CATALOG` selects the catalog (default `f1lab`).
3. Grant the app's service principal `USE CATALOG` on the catalog and `USE SCHEMA, SELECT` on the `bronze`, `silver`,
   `gold`, `ml`, `analysis` and `ops` schemas.

Step-by-step instructions, including the bundle alternative and troubleshooting, are in
[APP_DEPLOY.md](APP_DEPLOY.md).

## 3. Pages

Every page except Home and Data Quality starts with a **Season** and **Event** selector; only events that have the
required data are offered.

### Home
Headline metrics (seasons, events, laps, races with a strategy model, events with telemetry), a chart of
laps per season and session type, and when each layer was last processed. Use it to check that the data is current.

### 1. Driver Duel
Compare two laps from the same session: typically the two fastest qualifying laps.
* Choose the **session** (Q, R, sprint…), then **Driver A** and **Driver B** and their laps; the fastest lap of each
  driver is preselected.
* The **track map**, with numbered corners, is coloured by which driver is faster on each mini-segment.
* **Speed, throttle and brake traces** are plotted against distance, with the **cumulative gap** below them: where it
  rises, driver A is gaining.
* A **segment table** gives the time of each driver per segment.

Both laps are resampled onto the same 10 m grid, so the comparison is point by point. Available for weekends with
telemetry.

### 2. Tyre Degradation
How lap time grows with tyre age.
* **One race:** observed mean lap-time delta per tyre age (points) and the fitted curve (lines) per compound.
* **Circuit across seasons:** one compound at one circuit, one curve per season.
* **Regulation eras:** the era-level curves for 2018, 2019–2021, 2022–2025 and 2026.

Below the chart: fitted parameters (`a + b·age + c·age²`, average loss per lap over the first 20 laps) and, for a
race, every driver's stints.

### 3. Strategy Simulator
The main decision tool. For the chosen race it shows the **recommended strategy, its pit window** and the expected
race time of every candidate plan, with the spread over simulated races (P10–P90).

What-if controls in the sidebar:

| control | effect |
|---|---|
| Pit loss (s) | time lost by a stop at this circuit |
| Chance of ≥ 1 safety car (%) | rescales safety-car frequency |
| VSC frequency × | rescales virtual safety cars |
| Tyre wear multiplier per compound | makes a compound degrade faster or slower |
| Allowed compounds | e.g. simulate a race without the soft tyre |
| Pit early under SC if planned stop within (laps) | how eagerly the car reacts to a safety car |
| Simulated races | 250–4,000 Monte Carlo runs; more is smoother but slower |

Example: at the 2025 Italian GP the recommendation is soft → hard with a stop in laps 8–27. Raising the safety-car
chance to 70 % changes it to hard → soft with a stop around lap 37, because waiting for a cheap stop under a safety
car becomes worth it.

### 4. Race Review
Each driver's actual strategy replayed in the simulator and compared with the recommendation:
* **Expected Δ:** the average over simulated races with random safety cars: was the plan good given what was known
  before the race?
* **Hindsight Δ:** on the race's real safety-car and VSC laps, with the recommended plan allowed to react: was it
  good given what actually happened?

Positive Δ means the actual plan was slower. A timeline shows every driver's stints by compound next to the
model's plan, with safety-car and VSC laps shaded; a bar chart compares expected and hindsight Δ per driver; all
strategies the model evaluated are listed under an expander.

### 5. 2026 Regulations
The difference-in-differences results: a forest plot of effects with 95 % confidence intervals for the chosen
treatment year (2026, or 2022 for reference), an event study of the year-over-year change of any metric across
seasons, and, for circuits with telemetry in both 2025 and 2026, the speed profile of the top-10 qualifying laps
and the time gained or lost in slow corners, fast corners and straights.

### 6. Data Quality
The latest run of all 15 quality checks (status, severity, value, threshold), their history across runs, and why
race laps were excluded from modelling (safety car, in/out lap, outlier, …). Use it to judge how far to trust the
other pages.

## 4. Integration with the pipeline

The app has no data of its own. It reads:

| page | tables |
|---|---|
| Home | `gold.events`, `gold.driver_session_summary`, `gold.telemetry_lap_index`, `ml.strategy_params`, `ops.processing_log` |
| Driver Duel | `gold.telemetry_lap_index`, `silver.telemetry`, `gold.track_layout`, `gold.track_corners`, `bronze.drivers` (team colours) |
| Tyre Degradation | `ml.tyre_deg_fits`, `ml.tyre_deg_curves`, `ml.tyre_deg_points`, `gold.stints` |
| Strategy Simulator | `ml.strategy_params` (the simulator itself runs live in the app) |
| Race Review | `ml.race_review`, `ml.strategy_recommendations`, `gold.stints`, `gold.lap_features` |
| 2026 Regulations | `analysis.reg_did`, `analysis.reg_yoy`, `analysis.reg_speed_profile`, `analysis.reg_segment_delta` |
| Data Quality | `ops.dq_results`, `gold.lap_features` |

When the weekly job finishes, the new race appears in the app within 10 minutes (query results are cached for
600 s).

## 5. Known limitations

* Driver Duel and the speed-profile section of 2026 Regulations work only for weekends with telemetry (selected
  2025–2026 weekends in the Databricks Free Edition run).
* No strategy recommendation is made for wet races (more than 15 % of laps on intermediate or wet tyres).
* The simulator optimises one car in clean air; it ignores traffic, undercuts and track position, so it tends to
  recommend fewer stops than teams make.
* On Databricks the first query after the SQL warehouse has been idle can take up to a minute.
