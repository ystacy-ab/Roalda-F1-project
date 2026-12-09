"""Tyre degradation model.

Target: for clean, dry, green-flag race laps, the fuel-corrected lap time relative to the driver's
own median in that race (removes car/driver pace). Per race all compounds are fitted *jointly*:

    delta = sum_c 1[c] * (a_c + b_c * age + c_c * age^2)  +  gamma * race_lap

The common ``gamma`` term absorbs track evolution (rubbering-in) and any error in the assumed fuel
effect, both of which would otherwise be confounded with tyre age. The fit is robust (iteratively
trimmed least squares, residuals > 3 MAD dropped). Since every driver is centred on the same
reference, ``a_c`` also carries the pace offset between compounds.

Pooled levels use the race-detrended target (delta - gamma * (lap - mean lap)) and fit each compound
separately. The simulator falls back through the levels:

    race    (season, round, compound)
    circuit (circuit_id, regulation era, compound)   pooled across seasons of one era
    era     (regulation era, compound)

A fit is marked ``is_valid`` only if it has enough laps, spans enough tyre ages and is physically
plausible (tyres do not get faster with age inside the observed range, sane offsets). The observed
range ends at the 95th percentile of tyre age: the few very long stints are survivorship-biased
(only tyres that were still good were kept out), so beyond it the curve is extended linearly.

Outputs: ml.tyre_deg_fits, ml.tyre_deg_curves, ml.tyre_deg_points (binned observations).
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from ..config import Config
from ..storage import Lake
from ..spark import cache, unpersist

log = logging.getLogger(__name__)

DRY = ["SOFT", "MEDIUM", "HARD"]
FIT_SCHEMA = ("level string, season int, round int, circuit_id string, regulation_era string, compound string, "
              "a double, b double, c double, gamma double, n_laps int, rmse double, r2 double, life_min int, life_max int, "
              "deg_per_lap_s double, is_valid boolean")
FIT_COLS = [c.split()[0] for c in FIT_SCHEMA.split(", ")]
MIN_LAPS = {"race": 60, "circuit": 120, "era": 200}


def deg_curve(a: float, b: float, c: float, life_max: int, lives) -> np.ndarray:
    """Evaluate the fitted curve; beyond the observed range extend linearly with a non-negative slope
    (a quadratic must not bend back down to 'faster' tyres outside the data)."""
    lives = np.asarray(lives, float)
    lm = max(float(life_max), 1.0)
    inside = a + b * np.minimum(lives, lm) + c * np.minimum(lives, lm) ** 2
    slope = max(b + 2 * c * lm, 0.0)
    return inside + slope * np.maximum(lives - lm, 0.0)


def _deg_per_lap(a, b, c, life_max) -> float:
    hi = int(min(20, life_max))
    if hi <= 1:
        return float("nan")
    v = deg_curve(a, b, c, life_max, [1, hi])
    return float((v[1] - v[0]) / (hi - 1))


def plausible(a: float, b: float, c: float, life_min: int, life_max: int, n: int, level: str) -> bool:
    if n < MIN_LAPS.get(level, 60) or life_max - life_min < 10 or not np.isfinite([a, b, c]).all():
        return False
    lives = np.arange(max(life_min, 1), life_max + 1)
    slope = b + 2 * c * lives
    # small negative slopes are noise; clearly improving tyres are a bad fit (e.g. warm-up / traffic)
    return bool(slope.min() >= -0.02 and abs(a) < 3.0 and deg_curve(a, b, c, life_max, [life_max])[0] - (a + b + c) > -0.3)


def _robust_lstsq(X: np.ndarray, y: np.ndarray, iters: int = 4):
    keep = np.ones(len(y), bool)
    beta = None
    for _ in range(iters):
        beta, *_ = np.linalg.lstsq(X[keep], y[keep], rcond=None)
        r = y - X @ beta
        mad = np.median(np.abs(r[keep] - np.median(r[keep]))) * 1.4826 + 1e-6
        new_keep = np.abs(r) <= 3 * mad
        if new_keep.sum() < X.shape[1] + 5 or (new_keep == keep).all():
            break
        keep = new_keep
    return beta, keep


def robust_quadratic(x: np.ndarray, y: np.ndarray, iters: int = 4) -> dict | None:
    """Single-compound robust quadratic fit (used for pooled levels)."""
    x, y = np.asarray(x, float), np.asarray(y, float)
    ok = np.isfinite(x) & np.isfinite(y)
    x, y = x[ok], y[ok]
    if len(x) < 8 or np.ptp(x) < 3:
        return None
    X = np.column_stack([np.ones_like(x), x, x * x])
    beta, keep = _robust_lstsq(X, y, iters)
    a, b, c = (float(v) for v in beta)
    pred = X[keep] @ beta
    ss_res = float(np.sum((y[keep] - pred) ** 2))
    ss_tot = float(np.sum((y[keep] - y[keep].mean()) ** 2)) + 1e-9
    # "observed range" = bulk of the data: the sparse tail of very long stints is survivorship-biased
    lo, hi = int(x[keep].min()), int(np.percentile(x[keep], 95))
    return {"a": a, "b": b, "c": c, "n_laps": int(keep.sum()), "rmse": float(np.sqrt(ss_res / keep.sum())),
            "r2": 1 - ss_res / ss_tot, "life_min": lo, "life_max": hi, "deg_per_lap_s": _deg_per_lap(a, b, c, hi)}


def joint_race_fit(df: pd.DataFrame) -> tuple[dict[str, dict], float] | None:
    """All compounds of one race at once with a shared race-lap trend. Returns ({compound: fit}, gamma)."""
    comps = [c for c in DRY if (df["compound"] == c).sum() >= 8]
    if not comps:
        return None
    age = df["tyre_life"].to_numpy(float)
    lap = df["lap_number"].to_numpy(float)
    y = df["delta_to_driver_ref_s"].to_numpy(float)
    cols = []
    for c in comps:
        m = (df["compound"] == c).to_numpy(float)
        cols += [m, m * age, m * age * age]
    lap_c = lap - lap.mean()
    X = np.column_stack(cols + [lap_c])
    beta, keep = _robust_lstsq(X, y)
    gamma = float(beta[-1])
    fits = {}
    for i, c in enumerate(comps):
        sel = keep & (df["compound"] == c).to_numpy()
        if sel.sum() < 8:
            continue
        a, b, cc = (float(v) for v in beta[3 * i:3 * i + 3])
        pred = X[sel] @ beta
        ss_res = float(np.sum((y[sel] - pred) ** 2))
        ss_tot = float(np.sum((y[sel] - y[sel].mean()) ** 2)) + 1e-9
        lo, hi = int(age[sel].min()), int(np.percentile(age[sel], 95))
        fits[c] = {"a": a, "b": b, "c": cc, "n_laps": int(sel.sum()), "rmse": float(np.sqrt(ss_res / sel.sum())),
                   "r2": 1 - ss_res / ss_tot, "life_min": lo, "life_max": hi, "deg_per_lap_s": _deg_per_lap(a, b, cc, hi)}
    return fits, gamma


def _empty() -> pd.DataFrame:
    return pd.DataFrame(columns=FIT_COLS)


def _finish(rows: list[dict]) -> pd.DataFrame:
    if not rows:
        return _empty()
    out = pd.DataFrame(rows).reindex(columns=FIT_COLS)
    for k in ("season", "round", "n_laps", "life_min", "life_max"):
        out[k] = out[k].astype("Int32")
    out["is_valid"] = out["is_valid"].astype(bool)
    return out


def _race_fitter(pdf: pd.DataFrame) -> pd.DataFrame:
    res = joint_race_fit(pdf)
    if res is None:
        return _empty()
    fits, gamma = res
    rows = []
    for comp, f in fits.items():
        rows.append({"level": "race", "season": int(pdf["season"].iloc[0]), "round": int(pdf["round"].iloc[0]),
                     "circuit_id": pdf["circuit_id"].iloc[0], "regulation_era": pdf["regulation_era"].iloc[0],
                     "compound": comp, "gamma": gamma, **f,
                     "is_valid": plausible(f["a"], f["b"], f["c"], f["life_min"], f["life_max"], f["n_laps"], "race")})
    return _finish(rows)


def _pooled_fitter(level: str):
    # one-argument function: applyInPandas passes the group key too when the function takes two
    def fit(pdf: pd.DataFrame) -> pd.DataFrame:
        f = robust_quadratic(pdf["tyre_life"].to_numpy(), pdf["y_detrended"].to_numpy())
        if f is None:
            return _empty()
        row = {"level": level, "season": None, "round": None, "compound": pdf["compound"].iloc[0], "gamma": None,
               "circuit_id": pdf["circuit_id"].iloc[0] if level == "circuit" else None,
               "regulation_era": pdf["regulation_era"].iloc[0], **f,
               "is_valid": plausible(f["a"], f["b"], f["c"], f["life_min"], f["life_max"], f["n_laps"], level)}
        return _finish([row])
    return fit


def train_tyre_models(cfg: Config, lake: Lake, full: bool = False) -> dict:
    max_life = int(cfg.get("models.max_tyre_life", 60))
    laps = (lake.read("gold", "lap_features")
            .where((F.col("session") == "R") & F.col("is_clean") & F.col("compound").isin(*DRY)
                   & F.col("tyre_life").between(1, max_life) & F.col("delta_to_driver_ref_s").between(-5, 8))
            .select("season", "round", "circuit_id", "regulation_era", "compound", "tyre_life", "lap_number",
                    "delta_to_driver_ref_s"))
    laps = cache(laps)

    race = cache(laps.groupBy("season", "round").applyInPandas(_race_fitter, FIT_SCHEMA))
    gamma = race.groupBy("season", "round").agg(F.first("gamma").alias("gamma"))
    mean_lap = laps.groupBy("season", "round").agg(F.avg("lap_number").alias("mean_lap"))
    detr = (laps.join(gamma, ["season", "round"], "left").join(mean_lap, ["season", "round"])
            .withColumn("y_detrended", F.col("delta_to_driver_ref_s")
                        - F.coalesce(F.col("gamma"), F.lit(0.0)) * (F.col("lap_number") - F.col("mean_lap"))))
    circuit = detr.groupBy("circuit_id", "regulation_era", "compound").applyInPandas(_pooled_fitter("circuit"), FIT_SCHEMA)
    era = detr.groupBy("regulation_era", "compound").applyInPandas(_pooled_fitter("era"), FIT_SCHEMA)
    lake.overwrite(race.unionByName(circuit).unionByName(era), "ml", "tyre_deg_fits")

    # curves for plotting
    fits_pd = lake.read("ml", "tyre_deg_fits").toPandas()
    rows = []
    for _, f in fits_pd.iterrows():
        lives = np.arange(1, min(int(f["life_max"]) + 10, max_life) + 1)
        vals = deg_curve(f["a"], f["b"], f["c"], f["life_max"], lives)
        for life, v in zip(lives, vals):
            rows.append({k: f[k] for k in ("level", "season", "round", "circuit_id", "regulation_era", "compound", "is_valid")}
                        | {"tyre_life": int(life), "delta_s": float(v), "extrapolated": bool(life > f["life_max"])})
    curves = pd.DataFrame(rows)
    for k in ("season", "round"):
        curves[k] = curves[k].astype("Int32")
    lake.overwrite(lake.spark.createDataFrame(curves[["level", "season", "round", "circuit_id", "regulation_era", "compound",
                                                      "is_valid", "tyre_life", "delta_s", "extrapolated"]],
                                              "level string, season int, round int, circuit_id string, regulation_era string, "
                                              "compound string, is_valid boolean, tyre_life int, delta_s double, extrapolated boolean"),
                   "ml", "tyre_deg_curves")

    points = (detr.groupBy("season", "round", "circuit_id", "regulation_era", "compound", "tyre_life")
              .agg(F.avg("delta_to_driver_ref_s").alias("mean_delta_s"), F.avg("y_detrended").alias("mean_detrended_s"),
                   F.expr("percentile_approx(delta_to_driver_ref_s, 0.5)").alias("median_delta_s"),
                   F.stddev("delta_to_driver_ref_s").alias("std_delta_s"), F.count("*").alias("n")))
    lake.overwrite(points, "ml", "tyre_deg_points")
    unpersist(race)
    unpersist(laps)
    counts = fits_pd.groupby(["level", "is_valid"]).size().to_dict()
    log.info("tyre fits (level, valid): %s", counts)
    return {f"{k[0]}_{'valid' if k[1] else 'rejected'}": int(v) for k, v in counts.items()}
