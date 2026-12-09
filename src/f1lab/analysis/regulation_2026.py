"""The 2026 regulation change as a natural experiment.

2026 brought new power units (~50 % electric), active aerodynamics, smaller/lighter cars and
narrower tyres. Every circuit is its own control: we compare the 2025 -> 2026 change at a
circuit with the year-over-year changes the same circuit showed while the rules were stable
(2022 -> 2023, 2023 -> 2024, 2024 -> 2025). This is a difference-in-differences estimate

    DiD_c = Δ_c(2026) - mean_{y in stable} Δ_c(y),    effect = mean_c DiD_c

with a 95 % bootstrap confidence interval over circuits. The 2022 ground-effect change is run
through the same design (2021 -> 2022 vs 2018/19 -> 2019/20/21) as a reference point.

Outputs: analysis.reg_metrics, analysis.reg_yoy, analysis.reg_did, analysis.reg_speed_profile,
analysis.reg_segment_delta
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

from ..config import Config
from ..storage import Lake

log = logging.getLogger(__name__)

# metric -> (unit, compare as percentage change?)
METRICS = {
    "pole_lap_s": ("s", True),
    "top10_quali_median_s": ("s", True),
    "race_median_lap_s": ("s", True),
    "quali_top_speed_kph": ("km/h", False),
    "race_top_speed_kph": ("km/h", False),
    "deg_s_per_lap": ("s/lap", False),
    "pit_stops_per_driver": ("stops", False),
    "position_changes_per_driver": ("changes", False),
    "safety_cars": ("count", False),
}
TREATMENTS = {2026: [2023, 2024, 2025], 2022: [2019, 2020, 2021]}


def circuit_metrics(lake: Lake) -> pd.DataFrame:
    ev = lake.read("gold", "events").select("season", "round", "circuit_id", "event_name")
    dss = lake.read("gold", "driver_session_summary")
    q = dss.where("session = 'Q' AND best_lap_s IS NOT NULL")
    w = Window.partitionBy("season", "round").orderBy("best_lap_s")
    quali = (q.withColumn("rk", F.row_number().over(w)).groupBy("season", "round")
             .agg(F.min("best_lap_s").alias("pole_lap_s"),
                  F.expr("percentile_approx(CASE WHEN rk <= 10 THEN best_lap_s END, 0.5)").alias("top10_quali_median_s"),
                  F.expr("percentile_approx(top_speed_st, 0.5)").alias("quali_top_speed_kph")))
    r = dss.where("session = 'R'").withColumn("race_laps", F.max("laps_completed").over(Window.partitionBy("season", "round")))
    race = (r.groupBy("season", "round").agg(
        F.expr("percentile_approx(median_fc_lap_s, 0.5)").alias("race_median_lap_s"),
        F.expr("percentile_approx(top_speed_st, 0.5)").alias("race_top_speed_kph"),
        # finishers only, so retirements do not dilute the stop count
        F.avg(F.when(F.col("laps_completed") >= 0.9 * F.col("race_laps"), F.col("pit_count"))).alias("pit_stops_per_driver")))
    lf = lake.read("gold", "lap_features").where("session = 'R'")
    wl = Window.partitionBy("season", "round", "driver").orderBy("lap_number")
    moves = (lf.withColumn("prev_pos", F.lag("position").over(wl))
             .where(~F.col("is_pit_in_lap") & ~F.col("is_pit_out_lap") & ~F.col("is_sc") & ~F.col("is_vsc") & (F.col("lap_number") > 1))
             .groupBy("season", "round").agg((F.sum(F.abs(F.col("position") - F.col("prev_pos"))) / F.countDistinct("driver"))
                                             .alias("position_changes_per_driver")))
    deg = (lake.read("ml", "tyre_deg_fits").where("level = 'race' AND is_valid AND compound IN ('MEDIUM', 'HARD')")
           .groupBy("season", "round").agg(F.avg("deg_per_lap_s").alias("deg_s_per_lap")))
    sc = lake.read("gold", "safety_car_events").where("session = 'R'").select("season", "round", F.col("n_sc").alias("safety_cars"))
    df = (ev.join(quali, ["season", "round"], "left").join(race, ["season", "round"], "left")
          .join(moves, ["season", "round"], "left").join(deg, ["season", "round"], "left").join(sc, ["season", "round"], "left"))
    return df.toPandas()


def year_over_year(metrics: pd.DataFrame) -> pd.DataFrame:
    long = metrics.melt(id_vars=["season", "round", "circuit_id", "event_name"], value_vars=list(METRICS),
                        var_name="metric", value_name="value").dropna(subset=["value"])
    # one value per circuit-season (average if a circuit hosted two races in a season)
    long = long.groupby(["circuit_id", "season", "metric"], as_index=False)["value"].mean()
    prev = long.assign(season=long["season"] + 1).rename(columns={"value": "prev_value"})
    yoy = long.merge(prev, on=["circuit_id", "season", "metric"])
    pct = yoy["metric"].map(lambda m: METRICS[m][1])
    yoy["change"] = np.where(pct, 100 * (yoy["value"] / yoy["prev_value"] - 1), yoy["value"] - yoy["prev_value"])
    yoy["change_unit"] = np.where(pct, "%", yoy["metric"].map(lambda m: METRICS[m][0]))
    return yoy


def did(yoy: pd.DataFrame, treat_year: int, control_years: list[int], n_boot: int = 2000, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    rows = []
    for metric, g in yoy.groupby("metric"):
        t = g[g["season"] == treat_year].set_index("circuit_id")["change"]
        c = g[g["season"].isin(control_years)].groupby("circuit_id")["change"].mean()
        both = t.index.intersection(c.index)
        if len(both) < 3:
            continue
        d = (t[both] - c[both]).to_numpy()
        boots = rng.choice(d, (n_boot, len(d)), replace=True).mean(axis=1)
        rows.append({"metric": metric, "treatment_year": treat_year, "n_circuits": len(both),
                     "treated_mean_change": float(t[both].mean()), "control_mean_change": float(c[both].mean()),
                     "did_estimate": float(d.mean()), "ci_low": float(np.percentile(boots, 2.5)),
                     "ci_high": float(np.percentile(boots, 97.5)), "unit": g["change_unit"].iloc[0],
                     "significant": bool(np.percentile(boots, 2.5) > 0 or np.percentile(boots, 97.5) < 0)})
    return pd.DataFrame(rows)


def speed_profiles(lake: Lake, years=(2025, 2026), top_n: int = 10):
    """Mean speed along the lap for the top-N qualifying laps, for circuits with telemetry in both years."""
    if not lake.exists("gold", "telemetry_lap_index"):
        return None, None
    ev = lake.read("gold", "events").select("season", "round", "circuit_id")
    idx = (lake.read("gold", "telemetry_lap_index").where("session = 'Q' AND coverage_ok AND lap_time_s IS NOT NULL AND NOT deleted")
           .where(F.col("season").isin(*years)).join(ev, ["season", "round"]))
    w = Window.partitionBy("season", "round", "driver").orderBy("lap_time_s")
    best = idx.withColumn("rk", F.row_number().over(w)).where("rk = 1")
    w2 = Window.partitionBy("season", "round").orderBy("lap_time_s")
    best = best.withColumn("rk2", F.row_number().over(w2)).where(F.col("rk2") <= top_n)
    both = best.groupBy("circuit_id").agg(F.countDistinct("season").alias("n")).where(F.col("n") == len(years)).select("circuit_id")
    best = best.join(both, "circuit_id").select("season", "round", "session", "driver", "lap_number", "circuit_id")
    tel = lake.read("silver", "telemetry").join(best, ["season", "round", "session", "driver", "lap_number"])
    prof = (tel.groupBy("circuit_id", "season", "grid_idx").agg(F.avg("distance_m").alias("distance_m"), F.avg("speed").alias("speed"),
                                                               F.avg("throttle").alias("throttle"))
            .toPandas())
    seg = (lake.read("gold", "lap_segments").join(best, ["season", "round", "session", "driver", "lap_number"])
           .groupBy("circuit_id", "season", "segment").agg(F.avg("avg_speed").alias("avg_speed"), F.avg("min_speed").alias("min_speed"),
                                                           F.avg("segment_time_s").alias("segment_time_s")).toPandas())
    if seg.empty:
        return prof, None
    a, b = years
    pv = seg.pivot_table(index=["circuit_id", "segment"], columns="season", values=["avg_speed", "min_speed", "segment_time_s"]).reset_index()
    pv.columns = ["_".join(str(x) for x in c if x != "") for c in pv.columns]
    pv["speed_delta_kph"] = pv[f"avg_speed_{b}"] - pv[f"avg_speed_{a}"]
    pv["time_delta_s"] = pv[f"segment_time_s_{b}"] - pv[f"segment_time_s_{a}"]
    pv["segment_type"] = np.where(pv[f"min_speed_{a}"] < 160, "slow corner",
                                  np.where(pv[f"min_speed_{a}"] < 250, "fast corner", "straight"))
    return prof, pv


def run_regulation_analysis(cfg: Config, lake: Lake, full: bool = False) -> dict:
    m = circuit_metrics(lake)
    lake.overwrite(lake.spark.createDataFrame(m), "analysis", "reg_metrics")
    yoy = year_over_year(m)
    lake.overwrite(lake.spark.createDataFrame(yoy), "analysis", "reg_yoy")
    seasons = set(m["season"])
    results = [did(yoy, ty, [c for c in cy if c in seasons]) for ty, cy in TREATMENTS.items() if ty in seasons]
    res = pd.concat([r for r in results if len(r)], ignore_index=True) if results else pd.DataFrame()
    if len(res):
        lake.overwrite(lake.spark.createDataFrame(res), "analysis", "reg_did")
    prof, seg = speed_profiles(lake)
    if prof is not None and len(prof):
        lake.overwrite(lake.spark.createDataFrame(prof), "analysis", "reg_speed_profile")
    if seg is not None and len(seg):
        lake.overwrite(lake.spark.createDataFrame(seg), "analysis", "reg_segment_delta")
    summary = {r["metric"]: round(r["did_estimate"], 2) for _, r in res[res["treatment_year"] == 2026].iterrows()} if len(res) else {}
    log.info("2026 DiD: %s", summary)
    return summary
