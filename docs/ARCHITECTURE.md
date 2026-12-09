# F1 Strategy Lab: Technical Architecture

## 1. Overview

F1 Strategy Lab is a batch lakehouse. Raw files from four public sources land unchanged in a landing zone, are
parsed into bronze Delta tables, cleaned and reconciled in silver, turned into model-ready features in gold, and
consumed by the model, simulation and analysis layers (`ml`, `analysis`). A Streamlit application reads the
curated tables. Everything is driven by one task graph that runs either locally (`python -m f1lab run`) or as a
Databricks Workflows job; the code is identical in both places and only the configuration profile differs.

```
 Sources                      Lakehouse (Delta Lake, partitioned by season / round)                 Consumers
 ───────────────────────      ───────────────────────────────────────────────────────────────      ───────────────
 TracingInsights / FastF1 ─┐
 Jolpica-F1 (Ergast)      ─┼─► landing ─► bronze ─► silver ─► gold ─┬─► ml        (tyre fits,       ─► Streamlit app
 OpenF1 (2023+)           ─┤   raw files   parsed    cleaned   model │                lap-time GBT,      (Databricks App
 Season calendar          ─┘   in a Volume  as-is    flagged   ready │                strategies)        or local)
                                                                    ├─► analysis  (2026 DiD)       ─► reports/REPORT.md
                                                                    └─► ops       (quality, state)    + figures
```

## 2. Components

| Package / file | Responsibility |
|---|---|
| `src/f1lab/ingest/` | `calendar`, `timing` (laps, weather, race control, telemetry from TracingInsights or FastF1), `jolpica`, `openf1`. Rate-limited HTTP client with exponential backoff and `Retry-After` handling. |
| `src/f1lab/bronze.py` | Parses landing JSON into Delta in parallel (`mapInPandas`), adds lineage columns. |
| `src/f1lab/silver/` | `laps.py`: validity flags, compound normalisation, fuel load and fuel-corrected time. `telemetry.py`: GPS and range cleaning, alignment to a 10 m distance grid. |
| `src/f1lab/gold.py` | Curated tables: lap features, stints, strategies, pit loss and safety-car rates per circuit, telemetry segments, track layout. |
| `src/f1lab/quality.py` | 15 data-quality and cross-source checks written to `ops.dq_results`. |
| `src/f1lab/models/` | `tyre_deg.py` (robust quadratic fits per race, circuit and era), `laptime.py` (Spark ML GBT). |
| `src/f1lab/strategy/` | `simulator.py` (NumPy Monte Carlo), `batch.py` (one simulation per race, distributed with `applyInPandas`). |
| `src/f1lab/analysis/` | `regulation_2026.py` (difference-in-differences), `eda.py` (figures and `reports/REPORT.md`). |
| `src/f1lab/pipeline.py` | Task registry, dependency graph, CLI (`run`, `list`, `--from`, `--tasks`, `--full`). |
| `src/f1lab/storage.py` | `Lake` abstraction: paths or Unity Catalog tables, idempotent partition overwrite, processing log. |
| `jobs/run_task.py` | Entry point for one Databricks task. |
| `resources/`, `databricks.yml` | Databricks Asset Bundle: job and app definitions. |
| `app/` | Streamlit multipage application. |
| `conf/` | Profiles: `pipeline.yml` (full scope), `local.yml`, `databricks.yml`, `databricks_demo.yml`. |

## 3. Data flow and storage layout

| Layer | Content | Tables |
|---|---|---|
| landing | Raw files exactly as delivered: one column-oriented JSON per session and one JSON per telemetry lap; Jolpica and OpenF1 responses; calendars. A `_SUCCESS` marker per session makes ingestion restartable. | files |
| bronze | Parsed, typed, unmodified records with lineage columns `_source` and `_ingested_at`. | 22 (`laps`, `telemetry`, `weather`, `race_control`, `track_status`, `sessions`, `drivers`, `corners`, `calendar`, `jolpica_*`, `openf1_*`) |
| silver | Cleaned and conformed: laps with `invalid_reason` flags and fuel correction, telemetry on a 10 m grid, pit events, results, events. | 9 |
| gold | Model and product tables: `lap_features`, `stints`, `race_strategies`, `circuit_pit_loss`, `circuit_sc_rates`, `lap_segments`, `track_layout`, `telemetry_lap_index`, … | 14 |
| ml | Tyre fits and curves, lap-time metrics, importances, partial dependence, predictions, strategy parameters, recommendations, race review. | 10 |
| analysis | Regulation metrics, year-over-year changes, DiD estimates, speed profiles, segment deltas. | 5 |
| ops | `processing_log` (what was processed), `dq_results` (quality history). | 2 |

All tables are partitioned by `season` and `round` where the data has them.

### Why these storage choices

* **Delta Lake** gives ACID writes and dynamic partition overwrite. Re-running a task replaces exactly the
  partitions it produced, so every task is idempotent and a failed run can simply be repaired.
* **Partitioning by season / round** matches how the data arrives: one race weekend at a time. A weekly run
  touches only the new round's partitions, and analysts usually filter by season or event.
* **A raw landing zone** keeps the original files. Any downstream layer can be rebuilt (`--full`) without
  downloading again, which matters because the sources are rate limited.
* **Unity Catalog** (`<catalog>.<layer>.<table>`) on Databricks gives governed tables, SQL access for the app
  through a SQL warehouse, and automatic lineage. Raw files live in a Unity Catalog Volume.
* **Locally** the same layout is written as Delta directories; the app reads them with delta-rs, without Spark.

## 4. Incremental processing

* **Ingestion** fetches a session only after it has finished plus `availability_delay_hours`, and skips sessions
  that already have a `_SUCCESS` marker.
* **Bronze, silver and gold** record processed rounds in `ops.processing_log` and process only rounds whose
  upstream layer changed since (`Lake.dirty_rounds`); `--full` recomputes everything.
* **Models and analysis** are recomputed on every run, because they pool all seasons; their inputs are small
  compared with raw telemetry.

The effect on Databricks: the first full load took 62.7 min; the next run of the whole job took 14 min 12 s.

## 5. Orchestration

The task graph (`python -m f1lab list`):

```
calendar ─┬─► ingest_timing ─► ingest_telemetry ─┐
          ├─► ingest_jolpica ────────────────────┼─► bronze ─┬─► silver_laps ──────┬─► gold ─┬─► quality ──────────────────────┐
          └─► ingest_openf1 ─────────────────────┘           └─► silver_telemetry ─┘         ├─► laptime_model ─────────────────┤
                                                                                              ├─► tyre_model ─┬─► strategy ─────┼─► report
                                                                                              │               └─► regulation_2026 ┤
                                                                                              └──────────────────────────────────┘
```

* **Databricks:** one Workflows job, `f1-strategy-lab-pipeline`, with 15 tasks on serverless compute and one
  shared environment. It runs every Monday at 06:00 UTC, when the race weekend's data is available, with
  `max_concurrent_runs: 1`. The graph is at most four tasks wide, within the Free Edition limit of five
  concurrent tasks. Each task calls `jobs/run_task.py task <name> --profile <profile> --catalog <catalog>`.
* **Locally:** `python -m f1lab run` executes the same tasks in topological order; `scripts/run_weekly.sh` is the
  cron/launchd entry point.
* **Failure handling:** ingestion tasks retry; a failed `error`-severity quality check fails the run; because tasks
  are idempotent, Databricks *Repair run* re-executes only the failed tasks and their dependants.

Run of record: job run 859058735894551 (9 December 2026), all 15 tasks succeeded in 14 min 12 s.

## 6. Scalability

* Heavy steps run in Spark: JSON parsing (`mapInPandas`), telemetry alignment, feature building, the GBT model,
  and per-race simulations and tyre fits (`applyInPandas`), so they scale with the cluster.
* Volume is controlled by configuration, not code. `conf/pipeline.yml` describes the full scope (all sessions
  including practice, telemetry for every weekend, about 300–400 million rows); `databricks_demo.yml` and
  `local.yml` restrict telemetry to selected weekends to fit Free Edition quotas and a laptop.
* Incremental processing keeps the weekly cost proportional to one race weekend, not to the whole history.

## 7. Data quality design

`quality` runs after gold and appends every result to `ops.dq_results`, so quality is tracked over time and shown in
the app. Checks have a severity: `error` checks fail the workflow, `warn` checks are reported. They cover volume
(row counts, races with laps), integrity (duplicate keys, gold row count equal to silver), validity (lap times and
speeds in range, fuel correction never makes a lap faster), completeness (compound, GPS) and three cross-source
reconciliations (laps completed and pit-stop counts against Jolpica, stint compounds against OpenF1). All 15 pass
in the latest run; values are in the [analysis report](ANALYSIS_REPORT.md#2-data-quality).

## 8. Running on serverless: lessons

Three serverless specifics required changes, all handled in code:

* `DataFrame.cache()` is not always available on serverless (Spark Connect); `f1lab.spark.cache` falls back to the
  uncached DataFrame.
* Serverless runs a Python task inside IPython, where even `sys.exit(0)` marks the task as failed;
  `jobs/run_task.py` raises only on a non-zero return code.
* `sys.path` changes apply only to the driver. Python UDFs (`applyInPandas`) run in separate worker processes, so
  `jobs/run_task.py` ships the `f1lab` package to them as a zip artifact (`spark.addArtifacts(..., pyfile=True)`).

## 9. Configuration and secrets

Profiles in `conf/` inherit from each other (`extends:`) and set scope, paths, source endpoints and model
parameters; `--catalog` or `F1LAB_CATALOG` selects the Unity Catalog. No credentials are stored in the repository.
The optional FastF1 live-timing source reads `F1_USERNAME` / `F1_PASSWORD` from environment variables only; without
them the pipeline uses the public TracingInsights archives.
