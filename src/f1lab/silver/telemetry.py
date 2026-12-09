"""Silver telemetry: clean raw car/GPS samples and align every lap to a common distance grid.

Each lap is resampled onto ``grid_step_m`` points between 0 and the circuit's reference lap
length, so any two laps (same or different drivers) can be compared point by point.

Cleaning:
* channel range checks (speed 0..400, throttle 0..100, gear 0..8, rpm 0..16000, brake -> 0/1)
* GPS outliers: (0,0) fixes and position jumps inconsistent with the car's speed are dropped
* missing samples are linearly interpolated over distance (step channels use nearest value)
* laps whose distance coverage is not within ±3 % of the reference are flagged (coverage_ok)
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from ..config import Config
from ..storage import Lake

log = logging.getLogger(__name__)
PART = ["season", "round"]
GROUP = ["season", "round", "session", "driver", "lap_number"]

OUT_SCHEMA = (
    "season int, round int, session string, driver string, lap_number int, grid_idx int, distance_m double, "
    "time_s double, speed double, throttle double, brake double, gear int, rpm double, drs int, x double, y double, "
    "coverage double, coverage_ok boolean, gps_outliers int"
)
CONT = ["speed", "throttle", "rpm", "time_s"]
STEP = ["gear", "drs", "brake"]


def clean_gps(df: pd.DataFrame, max_extra_m: float = 30.0) -> tuple[pd.DataFrame, int]:
    """Mark GPS fixes as NaN if they are (0,0) or jump further than the car could have travelled."""
    df = df.copy()
    x, y = df["x"].to_numpy(float), df["y"].to_numpy(float)
    bad = (np.abs(x) < 1e-9) & (np.abs(y) < 1e-9) | ~np.isfinite(x) | ~np.isfinite(y)
    t = df["time_s"].to_numpy(float)
    v = np.nan_to_num(df["speed"].to_numpy(float)) / 3.6  # m/s
    # positions are in 1/10 m. Compare each fix with the previous good one.
    last = None
    for i in range(len(df)):
        if bad[i]:
            continue
        if last is not None:
            dt = max(t[i] - t[last], 1e-3)
            dist = np.hypot(x[i] - x[last], y[i] - y[last]) / 10.0
            allowed = max(v[i], v[last], 10.0) * dt * 1.5 + max_extra_m
            if dist > allowed:
                bad[i] = True
                continue
        last = i
    df.loc[bad, ["x", "y"]] = np.nan
    return df, int(bad.sum())


def align_lap(pdf: pd.DataFrame, step_m: float) -> pd.DataFrame:
    """Resample one lap onto the distance grid. ``pdf`` must contain ``ref_len``."""
    keys = {k: pdf[k].iloc[0] for k in GROUP}
    ref_len = float(pdf["ref_len"].iloc[0])
    df = pdf.sort_values("time_s").drop_duplicates("time_s")
    df = df[np.isfinite(df["distance_m"]) & np.isfinite(df["time_s"])]
    if len(df) < 10 or not np.isfinite(ref_len) or ref_len <= 0:
        return pd.DataFrame(columns=OUT_SCHEMA_COLS)

    df = df.assign(speed=df["speed"].clip(0, 400), throttle=df["throttle"].where(df["throttle"] <= 100).clip(0, 100),
                   gear=df["gear"].clip(0, 8), rpm=df["rpm"].clip(0, 16000), brake=(df["brake"].fillna(0) > 0).astype(float))
    df, n_bad = clean_gps(df)

    d = np.maximum.accumulate(df["distance_m"].to_numpy(float))
    d = d - d[0] if d[0] > 0 and d[0] < 50 else d  # padding sample before the line
    lap_len = d[-1]
    coverage = lap_len / ref_len
    # scale to the reference length so laps on different lines share a grid
    scale = ref_len / lap_len if 0.9 < coverage < 1.1 else 1.0
    d = d * scale
    grid = np.arange(0.0, ref_len, step_m)
    inside = grid <= d[-1] + step_m

    out = {"grid_idx": np.arange(len(grid), dtype=np.int32), "distance_m": grid}
    for c in CONT:
        vals = df[c].to_numpy(float)
        ok = np.isfinite(vals)
        out[c] = np.interp(grid, d[ok], vals[ok]) if ok.sum() >= 2 else np.full(len(grid), np.nan)
    for c in STEP:
        vals = df[c].to_numpy(float)
        ok = np.isfinite(vals)
        if ok.sum() >= 1:
            idx = np.clip(np.searchsorted(d[ok], grid), 0, ok.sum() - 1)
            out[c] = vals[ok][idx]
        else:
            out[c] = np.full(len(grid), np.nan)
    for c in ("x", "y"):
        vals = df[c].to_numpy(float)
        ok = np.isfinite(vals)
        out[c] = np.interp(grid, d[ok], vals[ok]) if ok.sum() >= 2 else np.full(len(grid), np.nan)
    res = pd.DataFrame(out)[inside]
    for k, v in keys.items():
        res[k] = v
    res["coverage"] = coverage
    res["coverage_ok"] = bool(0.97 <= coverage <= 1.03)
    res["gps_outliers"] = n_bad
    res["gear"] = res["gear"].round().astype("Int32")
    res["drs"] = res["drs"].round().astype("Int32")
    return res[OUT_SCHEMA_COLS]


OUT_SCHEMA_COLS = [c.strip().split(" ")[0] for c in OUT_SCHEMA.split(",")]


def build_silver_telemetry(cfg: Config, lake: Lake, full: bool = False) -> dict:
    if not lake.exists("bronze", "telemetry"):
        log.info("no bronze telemetry")
        return {}
    rounds = lake.dirty_rounds("bronze_telemetry", "silver_telemetry", full)
    tel = lake.read_rounds("bronze", "telemetry", rounds)
    if rounds is not None:
        tel_rounds = {(r["season"], r["round"]) for r in tel.select("season", "round").distinct().collect()}
        if not tel_rounds:
            log.info("silver telemetry: nothing new")
            return {"rounds": 0}
    step = float(cfg.get("telemetry.grid_step_m", 10.0))

    per_lap = tel.groupBy(*GROUP).agg(F.max("distance_m").alias("lap_len"))
    ref = (per_lap.where(F.col("lap_len").between(2500, 8000)).groupBy("season", "round")
           .agg(F.expr("percentile_approx(lap_len, 0.5)").alias("ref_len")))
    cols = GROUP + ["time_s", "distance_m", "speed", "throttle", "brake", "gear", "rpm", "drs", "x", "y"]
    aligned = (tel.select(*cols).join(F.broadcast(ref), ["season", "round"])
               .groupBy(*GROUP).applyInPandas(lambda pdf: align_lap(pdf, step), OUT_SCHEMA))
    lake.overwrite_partitions(aligned, "silver", "telemetry", PART)
    done = sorted({(r["season"], r["round"]) for r in ref.select("season", "round").collect()})
    lake.log_processed("silver_telemetry", done)
    lake.overwrite_partitions(ref, "silver", "circuit_reference_length", PART)
    return {"rounds": len(done)}
