# F1 Strategy Lab: Executive Summary

Big Data final project, APPS UCU, 2026. Track 1: Data Engineering, Analytics & ML.
Team: Anastasiia Yablunovska, Anastasia Liubenchuk, Tetiana Moroz, Daryna Nychyporuk.

## Problem

Formula 1 races are often decided by strategy: when to pit, which tyre compound to run and how fast the tyres lose
performance. Teams make these decisions on private data; fans, journalists and analysts only see the outcome. We
asked how much of that strategy can be reconstructed and evaluated from **public data only**, and how the
2026 regulation change affected racing.

## What we built

* **A lakehouse pipeline** on PySpark and Delta Lake that ingests four public sources (FastF1 live timing data via
  the TracingInsights archives, Jolpica-F1, OpenF1 and season calendars) for the 2018–2026 seasons and refines
  them through bronze, silver and gold layers. It is incremental (only new race weekends are processed), checked
  by 15 automated data-quality rules, and orchestrated as one Databricks Workflows job with 15 tasks, scheduled
  every Monday after the race weekend.
* **Models and analysis:** tyre degradation curves per race, circuit and era; a Spark ML gradient-boosted-trees
  lap-time model; a Monte Carlo strategy simulator with random safety cars; and a difference-in-differences study
  of the 2026 regulations.
* **A Streamlit web application** (deployable as a Databricks App) with six pages: Driver Duel, Tyre Degradation,
  Strategy Simulator, Race Review, 2026 Regulations and Data Quality.

## Scale

446 sessions, 196 race weekends, 295,223 laps, 4.6 million telemetry samples (selected 2025–2026 weekends) and
62 Delta tables across six layers. The full Databricks run from a notebook took 62.7 minutes; the scheduled job then re-ran
all 15 tasks incrementally in 14 minutes 12 seconds.

## Key findings

* **Tyres degrade faster in the ground-effect era.** In 2022–2025 the soft tyre loses 0.064 s per lap of age,
  against 0.027 s in 2018.
* **Lap times can be predicted from public data.** The lap-time model has a mean absolute error of 0.728 s on the
  unseen 2025 season, 28 % better than a compound-and-tyre-age baseline (1.006 s). Under the new 2026 rules the
  error grows to 1.064 s, still 20 % better than the baseline.
* **One stop is usually optimal for a single car in clean air.** The simulator recommends one stop in 148 of 178
  dry races. Teams matched the recommended number of stops in 53 % of 2,978 driver-races; the median expected cost
  of the actual plan is 10.6 s. Teams stop more often because traffic, undercuts and track position matter, which
  our simulator does not model.
* **2026 cars are 3–4 % slower.** Against each circuit's normal year-to-year change, the pole lap is 4.3 % slower
  (95 % CI 0.6–7.4 %) and the median race lap 3.0 % slower (0.8–4.8 %). Pit stops, safety cars, position changes
  and tyre degradation show no significant change.

## Limitations

The simulator optimises one car and ignores traffic and undercuts. Tyre wear is inferred from lap times only. The
2026 effect rests on one season, so confidence intervals are wide. Because of Databricks Free Edition quotas,
telemetry was loaded for selected weekends instead of the full 300–400 million rows; switching to the full scope
is a configuration change.

## Where to look

[README](../README.md) · [Technical architecture](ARCHITECTURE.md) · [Analysis report](ANALYSIS_REPORT.md) ·
[Data product guide](PRODUCT_GUIDE.md) · [References](REFERENCES.md)
