"""Gold layer: curated aggregates per lap, stint, driver and track segment, plus model features.

Tables (partitioned by season, round unless noted):
  lap_features            one row per lap + model features (tyre age, compound, fuel-corrected time,
                          track temperature, deltas to session / driver reference, qualifying gap)
  stints                  per driver stint: compound, length, pace, linear degradation slope
  race_strategies         per driver race: compound sequence, pit laps, result
  pit_stops               pit stops with estimated total pit loss
  driver_session_summary  per driver session: best / median laps, top speed, pit count
  session_weather         per session weather summary
  lap_segments            per lap minisector times and speeds (telemetry)
  track_layout            track map (x, y per distance point + segment) per event
  track_corners           corner positions per event
  telemetry_lap_index     laps that have aligned telemetry (for the app)
  safety_car_events       SC / VSC / red flag counts per race
  circuit_pit_loss        (unpartitioned) median green-flag pit loss per circuit and season
  circuit_sc_rates        (unpartitioned) safety car probability per lap per circuit (shrunk)
  events                  (unpartitioned) event dimension with data availability flags
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .config import Config
from .storage import Lake
from .spark import cache, unpersist

log = logging.getLogger(__name__)
PART = ["season", "round"]
KEY = ["season", "round", "session"]


def _median(col: str):
    return F.expr(f"percentile_approx({col}, 0.5)")


def lap_features(lake: Lake, rounds, events: DataFrame) -> DataFrame:
    laps = lake.read_rounds("silver", "laps", rounds)
    clean = F.col("is_clean")
    w_sess = Window.partitionBy(*KEY)
    w_drv = Window.partitionBy(*KEY, "driver")
    w_stint = Window.partitionBy(*KEY, "driver", "stint").orderBy("lap_number")

    q_best = (laps.where((F.col("session") == "Q") & F.col("lap_time_s").isNotNull() & ~F.col("deleted"))
              .groupBy("season", "round", "driver").agg(F.min("lap_time_s").alias("q_best_s")))
    q_best = q_best.withColumn("quali_gap_pct", (F.col("q_best_s") / F.min("q_best_s").over(Window.partitionBy("season", "round")) - 1) * 100)

    feats = (laps
             .withColumn("session_ref_s", F.expr("percentile_approx(CASE WHEN is_clean THEN fuel_corrected_lap_time_s END, 0.5)").over(w_sess))
             .withColumn("driver_ref_s", F.expr("percentile_approx(CASE WHEN is_clean THEN fuel_corrected_lap_time_s END, 0.5)").over(w_drv))
             .withColumn("lap_delta_s", F.col("fuel_corrected_lap_time_s") - F.col("session_ref_s"))
             .withColumn("delta_to_driver_ref_s", F.col("fuel_corrected_lap_time_s") - F.col("driver_ref_s"))
             .withColumn("stint_lap", F.row_number().over(w_stint))
             .join(q_best, ["season", "round", "driver"], "left")
             .join(F.broadcast(events.select("season", "round", "circuit_id")), ["season", "round"], "left"))
    return feats.select(
        "season", "round", "session", "event_name", "circuit_id", "regulation_era", "driver", "driver_number", "team",
        "lap_number", "stint", "stint_lap", "compound", "compound_raw", "tyre_life", "fresh_tyre", "position",
        "lap_time_s", "sector1_s", "sector2_s", "sector3_s", "fuel_kg", "fuel_corrected_lap_time_s",
        "session_ref_s", "driver_ref_s", "lap_delta_s", "delta_to_driver_ref_s", "q_best_s", "quali_gap_pct",
        "track_temp_c", "air_temp_c", "humidity", "rainfall", "speed_st", "speed_fl", "race_progress", "total_laps",
        "track_status", "is_sc", "is_vsc", "is_pit_in_lap", "is_pit_out_lap", "is_wet_compound", "deleted", "is_clean",
        "invalid_reason", "session_time_s", "pit_in_time_s", "pit_out_time_s")


def stints(feats: DataFrame) -> DataFrame:
    race = feats.where(F.col("session").isin("R", "S"))
    c = F.col("is_clean")
    x, y = F.when(c, F.col("tyre_life")), F.when(c, F.col("fuel_corrected_lap_time_s"))
    return (race.groupBy(*KEY, "driver", "team", "stint")
            .agg(F.first("compound", ignorenulls=True).alias("compound"),
                 F.min("lap_number").alias("start_lap"), F.max("lap_number").alias("end_lap"),
                 F.count("*").alias("n_laps"), F.sum(c.cast("int")).alias("n_clean_laps"),
                 F.min("tyre_life").alias("tyre_life_start"), F.max("tyre_life").alias("tyre_life_end"),
                 F.first("fresh_tyre", ignorenulls=True).alias("fresh_tyre"),
                 F.avg(y).alias("mean_fc_lap_s"), _median("CASE WHEN is_clean THEN fuel_corrected_lap_time_s END").alias("median_fc_lap_s"),
                 (F.covar_samp(x, y) / F.var_samp(x)).alias("deg_slope_s_per_lap"),
                 F.avg(F.when(c, F.col("track_temp_c"))).alias("avg_track_temp_c"),
                 F.max(F.col("is_sc").cast("int")).alias("had_sc"))
            .where(F.col("stint").isNotNull()))


def race_strategies(st: DataFrame, lake: Lake, rounds) -> DataFrame:
    w = Window.partitionBy(*KEY, "driver").orderBy("stint")
    seq = (st.where(F.col("compound").isNotNull())
           .withColumn("letter", F.substring("compound", 1, 1))
           .groupBy(*KEY, "driver", "team")
           .agg(F.sort_array(F.collect_list(F.struct("stint", "compound", "start_lap", "end_lap", "letter"))).alias("s"),
                F.max("end_lap").alias("laps_completed")))
    seq = (seq.withColumn("compounds", F.col("s.compound")).withColumn("stint_start_laps", F.col("s.start_lap"))
           .withColumn("stint_end_laps", F.col("s.end_lap"))
           .withColumn("strategy", F.concat_ws("-", F.col("s.letter")))
           .withColumn("n_stops", F.size("s") - 1)
           .withColumn("pit_laps", F.expr("slice(s.end_lap, 1, size(s) - 1)"))
           .drop("s"))
    if lake.exists("silver", "results"):
        res = lake.read("silver", "results").select("season", "round", "driver", "grid", "position", "status", "points",
                                                    "race_time_s", "finished").withColumn("session", F.lit("R"))
        seq = seq.join(res, ["season", "round", "session", "driver"], "left")
    return seq


def pit_stops(lake: Lake, rounds, feats: DataFrame) -> DataFrame:
    pits = lake.read_rounds("silver", "pit_events", rounds)
    ref = (feats.where(F.col("is_clean")).groupBy(*KEY, "driver")
           .agg(_median("lap_time_s").alias("driver_clean_median_s")))
    return (pits.join(ref, KEY + ["driver"], "left")
            .withColumn("pit_loss_s", F.col("in_out_laps_time_s") - 2 * F.col("driver_clean_median_s"))
            .withColumn("is_green_stop", ~F.col("under_sc") & ~F.col("under_vsc")))


def circuit_pit_loss(lake: Lake, events: DataFrame) -> DataFrame:
    p = (lake.read("gold", "pit_stops").where(F.col("is_green_stop") & (F.col("session") == "R")
                                              & F.col("pit_loss_s").between(8, 60))
         .join(events.select("season", "round", "circuit_id"), ["season", "round"]))
    by_season = p.groupBy("circuit_id", "season").agg(_median("pit_loss_s").alias("pit_loss_s"), F.count("*").alias("n_stops"),
                                                     _median("pit_lane_time_s").alias("pit_lane_time_s"),
                                                     _median("jolpica_duration_s").alias("jolpica_duration_s"))
    pooled = (p.groupBy("circuit_id").agg(_median("pit_loss_s").alias("pit_loss_s"), F.count("*").alias("n_stops"),
                                          _median("pit_lane_time_s").alias("pit_lane_time_s"),
                                          _median("jolpica_duration_s").alias("jolpica_duration_s"))
              .withColumn("season", F.lit(None).cast("int")))
    return by_season.unionByName(pooled)


def safety_car_events(lake: Lake, rounds, feats: DataFrame) -> DataFrame:
    ts = lake.read_rounds("silver", "track_status", rounds).where(F.col("session").isin("R", "S"))
    counts = ts.groupBy(*KEY).agg(F.sum(F.col("is_new_sc").cast("int")).alias("n_sc"),
                                  F.sum(F.col("is_new_vsc").cast("int")).alias("n_vsc"),
                                  F.sum((F.col("status") == "5").cast("int")).alias("n_red"))
    laps = (feats.where(F.col("session").isin("R", "S")).groupBy(*KEY)
            .agg(F.max("total_laps").alias("total_laps"),
                 F.countDistinct(F.when(F.col("is_sc"), F.col("lap_number"))).alias("sc_laps"),
                 F.countDistinct(F.when(F.col("is_vsc"), F.col("lap_number"))).alias("vsc_laps"),
                 F.avg(F.col("is_wet_compound").cast("double")).alias("wet_lap_share")))
    return laps.join(counts, KEY, "left").fillna(0, ["n_sc", "n_vsc", "n_red"])


def circuit_sc_rates(lake: Lake, events: DataFrame, prior_laps: float = 300.0) -> DataFrame:
    sc = lake.read("gold", "safety_car_events").where(F.col("session") == "R").join(
        events.select("season", "round", "circuit_id"), ["season", "round"])
    glob = sc.agg((F.sum("n_sc") / F.sum("total_laps")).alias("g_sc"), (F.sum("n_vsc") / F.sum("total_laps")).alias("g_vsc")).collect()[0]
    g_sc, g_vsc = float(glob["g_sc"] or 0.0), float(glob["g_vsc"] or 0.0)
    return (sc.groupBy("circuit_id").agg(F.count("*").alias("n_races"), F.sum("n_sc").alias("n_sc"), F.sum("n_vsc").alias("n_vsc"),
                                         F.sum("total_laps").alias("laps"), F.avg("sc_laps").alias("avg_sc_laps"))
            # empirical-Bayes shrinkage towards the global rate (prior worth `prior_laps` laps)
            .withColumn("p_sc_per_lap", (F.col("n_sc") + F.lit(g_sc * prior_laps)) / (F.col("laps") + prior_laps))
            .withColumn("p_vsc_per_lap", (F.col("n_vsc") + F.lit(g_vsc * prior_laps)) / (F.col("laps") + prior_laps))
            .withColumn("p_sc_race", 1 - F.pow(1 - F.col("p_sc_per_lap"), F.col("laps") / F.col("n_races"))))


def driver_session_summary(feats: DataFrame) -> DataFrame:
    return (feats.groupBy(*KEY, "event_name", "driver", "team")
            .agg(F.count("*").alias("n_laps"), F.sum(F.col("is_clean").cast("int")).alias("n_clean_laps"),
                 F.min(F.when(~F.col("deleted"), F.col("lap_time_s"))).alias("best_lap_s"),
                 _median("CASE WHEN is_clean THEN lap_time_s END").alias("median_clean_lap_s"),
                 _median("CASE WHEN is_clean THEN fuel_corrected_lap_time_s END").alias("median_fc_lap_s"),
                 F.max("speed_st").alias("top_speed_st"), F.sum(F.col("is_pit_in_lap").cast("int")).alias("pit_count"),
                 F.max("lap_number").alias("laps_completed"), F.first("quali_gap_pct", ignorenulls=True).alias("quali_gap_pct")))


def session_weather(lake: Lake, rounds) -> DataFrame:
    w = lake.read_rounds("silver", "weather", rounds).where("is_valid")
    return w.groupBy(*KEY).agg(F.avg("track_temp_c").alias("track_temp_avg"), F.min("track_temp_c").alias("track_temp_min"),
                               F.max("track_temp_c").alias("track_temp_max"), F.avg("air_temp_c").alias("air_temp_avg"),
                               F.avg("humidity").alias("humidity_avg"), F.avg(F.col("rainfall").cast("double")).alias("rain_share"))


# ---------------------------------------------------------------------------------------
# telemetry-derived
# ---------------------------------------------------------------------------------------
def lap_segments(lake: Lake, rounds, n_segments: int) -> DataFrame:
    tel = lake.read_rounds("silver", "telemetry", rounds).where("coverage_ok")
    lap = ["season", "round", "session", "driver", "lap_number"]
    n_pts = tel.groupBy("season", "round").agg((F.max("grid_idx") + 1).alias("n_pts"))
    t = tel.join(F.broadcast(n_pts), ["season", "round"]).withColumn(
        "segment", F.least(F.floor(F.col("grid_idx") * n_segments / F.col("n_pts")), F.lit(n_segments - 1)).cast("int"))
    seg = (t.groupBy(*lap, "segment")
           .agg(F.min("time_s").alias("seg_start_s"), F.max("time_s").alias("seg_last_s"),
                F.min("distance_m").alias("start_m"), F.max("distance_m").alias("end_m"),
                F.avg("speed").alias("avg_speed"), F.min("speed").alias("min_speed"), F.max("speed").alias("max_speed"),
                F.avg((F.col("throttle") >= 98).cast("double")).alias("full_throttle_share"),
                F.avg("brake").alias("brake_share")))
    w = Window.partitionBy(*lap).orderBy("segment")
    return (seg.withColumn("segment_time_s", F.coalesce(F.lead("seg_start_s").over(w), F.col("seg_last_s")) - F.col("seg_start_s"))
            .drop("seg_last_s"))


def track_layout(lake: Lake, rounds, feats: DataFrame, n_segments: int) -> DataFrame:
    tel = lake.read_rounds("silver", "telemetry", rounds).where("coverage_ok")
    has = tel.select("season", "round", "session", "driver", "lap_number").distinct()
    pref = F.when(F.col("session") == "Q", 0).when(F.col("session") == "R", 1).otherwise(2)
    best = (feats.where(F.col("lap_time_s").isNotNull() & ~F.col("deleted"))
            .join(has, ["season", "round", "session", "driver", "lap_number"])
            .withColumn("rk", F.row_number().over(Window.partitionBy("season", "round").orderBy(pref, "lap_time_s")))
            .where("rk = 1").select("season", "round", "session", "driver", "lap_number"))
    n_pts = tel.groupBy("season", "round").agg((F.max("grid_idx") + 1).alias("n_pts"))
    return (tel.join(best, ["season", "round", "session", "driver", "lap_number"]).join(n_pts, ["season", "round"])
            .select("season", "round", "grid_idx", "distance_m", "x", "y",
                    F.least(F.floor(F.col("grid_idx") * n_segments / F.col("n_pts")), F.lit(n_segments - 1)).cast("int").alias("segment"),
                    F.col("session").alias("ref_session"), F.col("driver").alias("ref_driver"), F.col("lap_number").alias("ref_lap")))


def telemetry_lap_index(lake: Lake, rounds, feats: DataFrame) -> DataFrame:
    tel = lake.read_rounds("silver", "telemetry", rounds)
    laps = tel.groupBy("season", "round", "session", "driver", "lap_number").agg(
        F.first("coverage_ok").alias("coverage_ok"), F.max("speed").alias("max_speed"))
    return laps.join(feats.select("season", "round", "session", "driver", "lap_number", "team", "lap_time_s", "compound",
                                  "tyre_life", "is_clean", "deleted", "event_name"),
                     ["season", "round", "session", "driver", "lap_number"], "left")


def build_gold(cfg: Config, lake: Lake, full: bool = False) -> dict:
    rounds = lake.dirty_rounds("silver", "gold", full)
    tel_rounds = lake.dirty_rounds("silver_telemetry", "gold_telemetry", full)
    n_seg = int(cfg.get("telemetry.n_segments", 25))
    events = lake.read("silver", "events")
    out = {}
    if rounds != []:
        feats = cache(lap_features(lake, rounds, events))
        lake.overwrite_partitions(feats, "gold", "lap_features", PART)
        st = cache(stints(feats))
        lake.overwrite_partitions(st, "gold", "stints", PART)
        lake.overwrite_partitions(race_strategies(st, lake, rounds), "gold", "race_strategies", PART)
        lake.overwrite_partitions(pit_stops(lake, rounds, feats), "gold", "pit_stops", PART)
        lake.overwrite_partitions(driver_session_summary(feats), "gold", "driver_session_summary", PART)
        lake.overwrite_partitions(safety_car_events(lake, rounds, feats), "gold", "safety_car_events", PART)
        if lake.exists("silver", "weather"):
            lake.overwrite_partitions(session_weather(lake, rounds), "gold", "session_weather", PART)
        lake.overwrite(circuit_pit_loss(lake, events), "gold", "circuit_pit_loss")
        lake.overwrite(circuit_sc_rates(lake, events), "gold", "circuit_sc_rates")
        processed = rounds if rounds is not None else [
            (r["season"], r["round"]) for r in feats.select("season", "round").distinct().collect()]
        lake.log_processed("gold", processed)
        out["rounds"] = len(processed)
        out["laps"] = feats.count()
        unpersist(feats, st)

    if lake.exists("silver", "telemetry") and tel_rounds != []:
        feats = lake.read_rounds("gold", "lap_features", tel_rounds)
        lake.overwrite_partitions(lap_segments(lake, tel_rounds, n_seg), "gold", "lap_segments", PART)
        lake.overwrite_partitions(track_layout(lake, tel_rounds, feats, n_seg), "gold", "track_layout", PART)
        lake.overwrite_partitions(telemetry_lap_index(lake, tel_rounds, feats), "gold", "telemetry_lap_index", PART)
        if lake.exists("bronze", "corners"):
            corners = (lake.read_rounds("bronze", "corners", tel_rounds)
                       .withColumn("pref", F.when(F.col("session") == "Q", 0).otherwise(1))
                       .withColumn("rk", F.dense_rank().over(Window.partitionBy("season", "round").orderBy("pref", "session")))
                       .where("rk = 1").drop("rk", "pref", "_source", "_ingested_at"))
            lake.overwrite_partitions(corners, "gold", "track_corners", PART)
        done = tel_rounds if tel_rounds is not None else [
            (r["season"], r["round"]) for r in lake.read("silver", "telemetry").select("season", "round").distinct().collect()]
        lake.log_processed("gold_telemetry", done)
        out["telemetry_rounds"] = len(done)

    # event dimension with availability flags
    tel_ev = (lake.read("gold", "telemetry_lap_index").select("season", "round").distinct().withColumn("has_telemetry", F.lit(True))
              if lake.exists("gold", "telemetry_lap_index") else None)
    sc = lake.read("gold", "safety_car_events").where("session = 'R'").select("season", "round", "wet_lap_share", "total_laps")
    ev = events.join(sc, ["season", "round"], "left").withColumn("has_race_laps", F.col("total_laps").isNotNull())
    if tel_ev is not None:
        ev = ev.join(tel_ev, ["season", "round"], "left")
    else:
        ev = ev.withColumn("has_telemetry", F.lit(False))
    ev = ev.fillna(False, ["has_telemetry"]).withColumn("is_wet_race", F.coalesce(F.col("wet_lap_share") > 0.15, F.lit(False)))
    lake.overwrite(ev, "gold", "events")
    return out
