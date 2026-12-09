"""Batch strategy job: per-race simulator parameters, recommendations and race review.

Parameters come from the gold/ml tables with a fallback hierarchy:
  tyre models  race fit -> circuit+era fit -> era fit
  pit loss     circuit+season (>= 5 green stops) -> circuit pooled -> global median
  SC / VSC     circuit rates (empirical-Bayes shrunk towards the global rate)

The Monte Carlo runs distributed: one pandas UDF call per race (groupBy(...).applyInPandas).
Outputs: ml.strategy_params, ml.strategy_recommendations, ml.race_review
"""
from __future__ import annotations

import json
import logging

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from ..config import Config
from ..storage import Lake
from .simulator import DRY, CompoundModel, RaceParams, Strategy, evaluate_actual, recommend

log = logging.getLogger(__name__)

REC_SCHEMA = ("season int, round int, event_name string, rank int, strategy string, compounds string, pit_laps string, "
              "description string, n_stops int, mean_s double, std_s double, p10_s double, p50_s double, p90_s double, "
              "prob_best double, delta_to_best_s double, is_recommended boolean, pit_windows string, sc_share double")
REVIEW_SCHEMA = ("season int, round int, event_name string, driver string, team string, position double, "
                 "actual_strategy string, actual_pit_laps string, recommended_strategy string, recommended_pit_laps string, "
                 "actual_expected_s double, recommended_expected_s double, expected_delta_s double, prob_actual_faster double, "
                 "actual_hindsight_s double, recommended_hindsight_s double, hindsight_delta_s double, comparable boolean, note string")


def _pick_fit(fits: pd.DataFrame, season, rnd, circuit, era, compound):
    for level, cond in [("race", (fits["season"] == season) & (fits["round"] == rnd)),
                        ("circuit", (fits["circuit_id"] == circuit) & (fits["regulation_era"] == era)),
                        ("era", fits["regulation_era"] == era)]:
        sel = fits[(fits["level"] == level) & cond & (fits["compound"] == compound) & fits["is_valid"]]
        if len(sel):
            r = sel.iloc[0]
            return CompoundModel(float(r["a"]), float(r["b"]), float(r["c"]), int(r["life_max"]), level)
    return None


def build_params(cfg: Config, lake: Lake) -> list[RaceParams]:
    feats = lake.read("gold", "lap_features").where("session = 'R'")
    races = (feats.groupBy("season", "round", "event_name", "circuit_id", "regulation_era")
             .agg(F.max("total_laps").alias("total_laps"), F.first("session_ref_s", ignorenulls=True).alias("base_lap_s"))
             .toPandas())
    neutral = (feats.groupBy("season", "round", "lap_number")
               .agg(F.avg(F.col("is_sc").cast("double")).alias("sc"), F.avg(F.col("is_vsc").cast("double")).alias("vsc"))
               .toPandas())
    fits = lake.read("ml", "tyre_deg_fits").toPandas()
    pit = lake.read("gold", "circuit_pit_loss").toPandas()
    sc = lake.read("gold", "circuit_sc_rates").toPandas()
    wet = lake.read("gold", "events").select("season", "round", "is_wet_race").toPandas()
    wet_set = {(int(r.season), int(r.round)) for r in wet.itertuples() if r.is_wet_race}
    global_pit = float(pit.loc[pit["season"].isna(), "pit_loss_s"].median()) if len(pit) else 22.0
    g_sc = float(sc["p_sc_per_lap"].median()) if len(sc) else 0.012
    g_vsc = float(sc["p_vsc_per_lap"].median()) if len(sc) else 0.008
    s = cfg.get("strategy")

    out = []
    for r in races.itertuples():
        if not r.total_laps or not np.isfinite(r.base_lap_s or np.nan) or (int(r.season), int(r.round)) in wet_set:
            continue
        comps = {c: m for c in DRY if (m := _pick_fit(fits, r.season, r.round, r.circuit_id, r.regulation_era, c))}
        if len(comps) < 2:
            continue
        ps = pit[(pit["circuit_id"] == r.circuit_id) & (pit["season"] == r.season) & (pit["n_stops"] >= 5)]
        pp = pit[(pit["circuit_id"] == r.circuit_id) & pit["season"].isna() & (pit["n_stops"] >= 5)]
        pit_loss, pit_src = ((float(ps["pit_loss_s"].iloc[0]), "circuit_season") if len(ps) else
                             (float(pp["pit_loss_s"].iloc[0]), "circuit") if len(pp) else (global_pit, "global"))
        scr = sc[sc["circuit_id"] == r.circuit_id]
        p_sc = float(scr["p_sc_per_lap"].iloc[0]) if len(scr) else g_sc
        p_vsc = float(scr["p_vsc_per_lap"].iloc[0]) if len(scr) else g_vsc
        nl = neutral[(neutral["season"] == r.season) & (neutral["round"] == r.round)].set_index("lap_number")
        actual_neutral = [int(1 if nl.at[l, "sc"] >= 0.5 else 2 if nl.at[l, "vsc"] >= 0.5 else 0) if l in nl.index else 0
                          for l in range(1, int(r.total_laps) + 1)]
        out.append(RaceParams(
            season=int(r.season), round=int(r.round), event_name=r.event_name, total_laps=int(r.total_laps),
            base_lap_s=float(r.base_lap_s), compounds=comps, pit_loss_s=pit_loss, p_sc=p_sc, p_vsc=p_vsc,
            fuel_start_kg=cfg.start_fuel_kg(int(r.season)), fuel_effect=float(cfg.get("domain.fuel_effect_s_per_kg")),
            sc_lap_factor=s["sc_lap_time_factor"], vsc_lap_factor=s["vsc_lap_time_factor"], sc_pit_factor=s["sc_pit_loss_factor"],
            vsc_pit_factor=s["vsc_pit_loss_factor"], sc_duration=tuple(s["sc_duration_laps"]), vsc_duration=tuple(s["vsc_duration_laps"]),
            lap_noise_s=s["lap_noise_s"], actual_neutral=actual_neutral,
            sources={"pit_loss": pit_src, "tyres": {c: m.source for c, m in comps.items()},
                     "sc": "circuit" if len(scr) else "global"}))
    return out


def _rec_udf(s: dict):
    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        p = RaceParams.from_json(pdf["params_json"].iloc[0])
        res = recommend(p, n_sims=s["n_simulations"], max_stops=s["max_stops"], min_stint=s["min_stint_laps"],
                        step=s["pit_lap_step"], top_k=s["top_k_for_monte_carlo"], tolerance_s=s["pit_window_tolerance_s"],
                        reaction_window=s["sc_reaction_window"], seed=s["seed"])
        best_mean = res["mc"][0]["mean_s"]
        rows = []
        for i, r in enumerate(res["mc"][:15]):
            st: Strategy = r["strategy"]
            rows.append({"season": p.season, "round": p.round, "event_name": p.event_name, "rank": i + 1, "strategy": st.name,
                         "compounds": json.dumps(list(st.compounds)), "pit_laps": json.dumps(list(st.pit_laps)),
                         "description": st.describe(p.total_laps), "n_stops": len(st.pit_laps), "mean_s": r["mean_s"],
                         "std_s": r["std_s"], "p10_s": r["p10_s"], "p50_s": r["p50_s"], "p90_s": r["p90_s"],
                         "prob_best": r["prob_best"], "delta_to_best_s": r["mean_s"] - best_mean, "is_recommended": i == 0,
                         "pit_windows": json.dumps(res["windows"]) if i == 0 else None, "sc_share": r["sc_share"]})
        return pd.DataFrame(rows)
    return run


def _review_udf(s: dict):
    def run(pdf: pd.DataFrame) -> pd.DataFrame:
        p = RaceParams.from_json(pdf["params_json"].iloc[0])
        rec = Strategy(tuple(json.loads(pdf["rec_compounds"].iloc[0])), tuple(json.loads(pdf["rec_pit_laps"].iloc[0])))
        rows = []
        for r in pdf.itertuples():
            comps = list(r.compounds) if r.compounds is not None else []
            pits = [int(x) for x in (r.pit_laps if r.pit_laps is not None else [])]
            base = {"season": p.season, "round": p.round, "event_name": p.event_name, "driver": r.driver, "team": r.team,
                    "position": float(r.position) if r.position is not None and not pd.isna(r.position) else None,
                    "actual_strategy": "-".join(c[0] for c in comps), "actual_pit_laps": json.dumps(pits),
                    "recommended_strategy": rec.name, "recommended_pit_laps": json.dumps(list(rec.pit_laps))}
            note = None
            if not comps or any(c not in p.compounds for c in comps):
                note = "wet or unknown compound"
            elif (r.laps_completed or 0) < p.total_laps - 2:
                note = "did not finish"
            elif len(comps) != len(pits) + 1:
                note = "inconsistent stints"
            if note:
                rows.append({**base, "comparable": False, "note": note})
                continue
            ev = evaluate_actual(p, Strategy(tuple(comps), tuple(pits)), rec, n_sims=min(s["n_simulations"], 1000),
                                 seed=s["seed"], reaction_window=s["sc_reaction_window"], min_stint=1)
            rows.append({**base, **ev, "comparable": True, "note": None})
        cols = [c.split()[0] for c in REVIEW_SCHEMA.split(", ")]
        return pd.DataFrame(rows).reindex(columns=cols)
    return run


def run_strategy(cfg: Config, lake: Lake, full: bool = False) -> dict:
    params = build_params(cfg, lake)
    log.info("strategy: %d races with parameters", len(params))
    pdf = pd.DataFrame([{"season": p.season, "round": p.round, "event_name": p.event_name, "params_json": p.to_json(),
                         "total_laps": p.total_laps, "pit_loss_s": p.pit_loss_s, "p_sc_per_lap": p.p_sc,
                         "p_vsc_per_lap": p.p_vsc, "base_lap_s": p.base_lap_s} for p in params])
    spark = lake.spark
    pdf_spark = spark.createDataFrame(pdf)
    lake.overwrite(pdf_spark, "ml", "strategy_params")
    s = dict(cfg.get("strategy"))

    n_part = max(1, min(len(pdf), 64))
    recs = (lake.read("ml", "strategy_params").repartition(n_part, "season", "round")
            .groupBy("season", "round").applyInPandas(_rec_udf(s), REC_SCHEMA))
    lake.overwrite(recs, "ml", "strategy_recommendations", ["season"])

    best = (lake.read("ml", "strategy_recommendations").where("is_recommended")
            .select("season", "round", F.col("compounds").alias("rec_compounds"), F.col("pit_laps").alias("rec_pit_laps")))
    actual = (lake.read("gold", "race_strategies").where("session = 'R'")
              .select("season", "round", "driver", "team", "compounds", "pit_laps", "laps_completed", "position"))
    review_in = (actual.join(lake.read("ml", "strategy_params").select("season", "round", "params_json"), ["season", "round"])
                 .join(best, ["season", "round"]))
    review = review_in.repartition(n_part, "season", "round").groupBy("season", "round").applyInPandas(_review_udf(s), REVIEW_SCHEMA)
    lake.overwrite(review, "ml", "race_review", ["season"])
    rv = lake.read("ml", "race_review").where("comparable").agg(
        F.count("*").alias("n"), F.expr("percentile_approx(expected_delta_s, 0.5)").alias("median_delta")).collect()[0]
    return {"races": len(params), "reviewed_drivers": rv["n"], "median_expected_delta_s": rv["median_delta"]}
