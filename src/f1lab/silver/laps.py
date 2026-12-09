"""Silver layer for lap-level data.

* silver.laps            every lap with validity flags (in/out lap, SC/VSC/red flag, deleted,
                         inaccurate, outlier), normalised compound, fuel load and fuel-corrected time
* silver.track_status    track-status periods (green / yellow / SC / VSC / red) with start/end
* silver.race_control    cleaned race control messages with SC/VSC/red-flag event markers
* silver.weather         range-checked weather samples
* silver.pit_events      pit stops: pit-lane time (timing), stop duration (Jolpica, OpenF1)
* silver.events          event dimension (calendar + Jolpica circuit + F1 circuit key)
* silver.results         classified results (Jolpica) keyed by driver abbreviation
"""
from __future__ import annotations

import logging

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ..config import DRY_COMPOUND_ORDER, WET_COMPOUNDS, Config
from ..storage import Lake
from ..spark import cache, unpersist

log = logging.getLogger(__name__)
PART = ["season", "round"]
KEY = ["season", "round", "session"]


# --------------------------------------------------------------------------------------
# compound normalisation (2018 used named compounds: HYPERSOFT, ULTRASOFT, ...)
# --------------------------------------------------------------------------------------
def compound_mapping(observed: pd.DataFrame) -> pd.DataFrame:
    """observed: season, round, compound_raw -> adds `compound` (SOFT/MEDIUM/HARD/INTERMEDIATE/WET).

    The three dry compounds nominated for an event are mapped by relative softness, which is
    how Pirelli has labelled them since 2019 (C1..C5 -> HARD/MEDIUM/SOFT per event).
    """
    rows = []
    for (season, rnd), g in observed.groupby(["season", "round"]):
        raw = set(g["compound_raw"].dropna())
        dry = sorted([c for c in raw if c in DRY_COMPOUND_ORDER], key=DRY_COMPOUND_ORDER.index)
        named = any(c not in ("SOFT", "MEDIUM", "HARD") for c in dry)
        mapping = {}
        if named:
            labels = {1: ["MEDIUM"], 2: ["SOFT", "MEDIUM"], 3: ["SOFT", "MEDIUM", "HARD"]}
            if len(dry) > 3:  # extra compounds seen in practice: keep the three most used softest-first
                counts = g[g["compound_raw"].isin(dry)].groupby("compound_raw")["n"].sum().sort_values(ascending=False)
                dry = sorted(list(counts.index[:3]), key=DRY_COMPOUND_ORDER.index)
            mapping = dict(zip(dry, labels.get(len(dry), [])))
        for c in raw:
            if c in WET_COMPOUNDS:
                mapping[c] = c
            elif c in ("SOFT", "MEDIUM", "HARD") and not named:
                mapping[c] = c
        for c in raw:
            rows.append({"season": int(season), "round": int(rnd), "compound_raw": c, "compound": mapping.get(c)})
    return pd.DataFrame(rows, columns=["season", "round", "compound_raw", "compound"])


def _status_has(col: str, codes: str):
    expr = None
    for code in codes:
        c = F.coalesce(F.col(col), F.lit("")).contains(code)
        expr = c if expr is None else expr | c
    return expr


def build_laps(cfg: Config, lake: Lake, rounds) -> DataFrame:
    laps = lake.read_rounds("bronze", "laps", rounds).drop("_source", "_ingested_at")
    sessions = lake.read_rounds("bronze", "sessions", rounds).select(*KEY, "event_name", "total_laps")

    # compound mapping per event
    obs = (laps.where(F.col("compound_raw").isNotNull() & ~F.col("compound_raw").isin("None", "UNKNOWN", "TEST_UNKNOWN", "nan"))
           .groupBy("season", "round", "compound_raw").agg(F.count("*").alias("n")).toPandas())
    cmap = lake.spark.createDataFrame(compound_mapping(obs), "season int, round int, compound_raw string, compound string") \
        if not obs.empty else None
    if cmap is not None:
        laps = laps.join(F.broadcast(cmap), ["season", "round", "compound_raw"], "left")
    else:
        laps = laps.withColumn("compound", F.lit(None).cast("string"))

    # race length: official total laps when known, else leader's lap count
    max_lap = laps.groupBy(*KEY).agg(F.max("lap_number").alias("max_lap"))
    race_laps_r = (laps.where(F.col("session") == "R").groupBy("season", "round")
                   .agg(F.max("lap_number").alias("race_laps_r")))
    laps = (laps.join(sessions, KEY, "left").join(max_lap, KEY, "left").join(race_laps_r, ["season", "round"], "left")
            .withColumn("total_laps", F.coalesce(F.col("total_laps").cast("int"), F.col("max_lap"))))

    # flags
    is_race = F.col("session").isin("R", "S")
    laps = (laps
            .withColumn("is_pit_in_lap", F.col("pit_in_time_s").isNotNull())
            .withColumn("is_pit_out_lap", F.col("pit_out_time_s").isNotNull())
            .withColumn("is_first_lap", is_race & (F.col("lap_number") == 1))
            .withColumn("is_sc", _status_has("track_status", "4"))
            .withColumn("is_vsc", _status_has("track_status", "67"))
            .withColumn("is_red_flag", _status_has("track_status", "5"))
            .withColumn("is_yellow", _status_has("track_status", "2"))
            .withColumn("is_wet_compound", F.col("compound").isin(*WET_COMPOUNDS))
            .withColumn("deleted", F.coalesce(F.col("deleted"), F.lit(False)))
            .withColumn("is_accurate", F.coalesce(F.col("is_accurate"), F.lit(False))))

    base_ok = (F.col("lap_time_s").isNotNull() & ~F.col("is_pit_in_lap") & ~F.col("is_pit_out_lap") & ~F.col("is_first_lap")
               & ~F.col("is_sc") & ~F.col("is_vsc") & ~F.col("is_red_flag") & ~F.col("deleted"))
    w = Window.partitionBy(*KEY, "driver")
    laps = laps.withColumn("driver_median_s", F.expr("percentile_approx(CASE WHEN lap_time_s IS NOT NULL "
                                                     "AND pit_in_time_s IS NULL AND pit_out_time_s IS NULL "
                                                     "AND NOT is_sc AND NOT is_vsc AND NOT is_red_flag AND NOT deleted "
                                                     "THEN lap_time_s END, 0.5)").over(w))
    pct = float(cfg.get("domain.outlier_pct", 1.07))
    laps = laps.withColumn("is_outlier", F.col("lap_time_s") > F.col("driver_median_s") * pct)

    reasons = F.concat_ws(",",
        F.when(F.col("lap_time_s").isNull(), F.lit("no_time")),
        F.when(F.col("is_pit_in_lap"), F.lit("in_lap")), F.when(F.col("is_pit_out_lap"), F.lit("out_lap")),
        F.when(F.col("is_first_lap"), F.lit("first_lap")), F.when(F.col("is_sc"), F.lit("safety_car")),
        F.when(F.col("is_vsc"), F.lit("vsc")), F.when(F.col("is_red_flag"), F.lit("red_flag")),
        F.when(F.col("deleted"), F.lit("deleted")), F.when(~F.col("is_accurate"), F.lit("inaccurate")),
        F.when(F.coalesce(F.col("is_outlier"), F.lit(False)), F.lit("outlier")))
    laps = (laps.withColumn("invalid_reason", F.when(reasons == "", F.lit(None)).otherwise(reasons))
            .withColumn("is_clean", base_ok & F.col("is_accurate") & ~F.coalesce(F.col("is_outlier"), F.lit(False))))

    # fuel model (race sessions only): linear burn, fuel at mid-lap
    # Cover every configured season, not only a --seasons override: rounds of other seasons can still be
    # recomputed (e.g. --full), and a missing key would silently give them zero fuel.
    fuel_seasons = sorted({int(s) for s in cfg.get("scope.seasons")} | set(cfg.seasons)
                          | {int(s) for s in cfg.get("domain.start_fuel_kg")})
    fuel_seasons = range(fuel_seasons[0], fuel_seasons[-1] + 1)
    start_fuel = F.create_map(*[x for s in fuel_seasons for x in (F.lit(s), F.lit(cfg.start_fuel_kg(s)))])
    fuel_start = F.when(F.col("session") == "R", start_fuel[F.col("season")]).when(
        F.col("session") == "S",
        start_fuel[F.col("season")] * F.least(F.lit(1.0), F.col("total_laps") / F.coalesce(F.col("race_laps_r"), F.col("total_laps") * 3)) * 1.1)
    k = float(cfg.get("domain.fuel_effect_s_per_kg", 0.03))
    laps = (laps.withColumn("fuel_kg", F.when(is_race, F.greatest(F.lit(0.0),
                                fuel_start * (1 - (F.col("lap_number") - 0.5) / F.col("total_laps")))))
            .withColumn("fuel_corrected_lap_time_s", F.when(is_race, F.col("lap_time_s") - F.lit(k) * F.col("fuel_kg"))
                        .otherwise(F.col("lap_time_s")))
            .withColumn("race_progress", F.when(is_race, F.col("lap_number") / F.col("total_laps")))
            .withColumn("regulation_era", F.create_map(*[x for s in range(2010, 2031) for x in (F.lit(s), F.lit(cfg.era_of(s)))])[F.col("season")]))
    return laps.drop("max_lap", "race_laps_r", "driver_median_s")


def build_track_status(lake: Lake, rounds) -> DataFrame:
    ts = lake.read_rounds("bronze", "track_status", rounds).drop("_source", "_ingested_at")
    w = Window.partitionBy(*KEY).orderBy("session_time_s")
    labels = F.create_map(*[F.lit(x) for kv in {"1": "green", "2": "yellow", "4": "safety_car", "5": "red_flag",
                                                    "6": "vsc", "7": "vsc_ending"}.items() for x in kv])
    return (ts.withColumn("end_time_s", F.lead("session_time_s").over(w))
            .withColumn("status_label", F.coalesce(labels[F.col("status")], F.lit("other")))
            .withColumn("is_new_sc", (F.col("status") == "4") & (F.coalesce(F.lag("status").over(w), F.lit("")) != "4"))
            .withColumn("is_new_vsc", (F.col("status") == "6") & ~F.coalesce(F.lag("status").over(w), F.lit("")).isin("6", "7"))
            .withColumnRenamed("session_time_s", "start_time_s"))


def build_race_control(lake: Lake, rounds) -> DataFrame:
    rc = lake.read_rounds("bronze", "race_control", rounds).drop("_source", "_ingested_at").dropDuplicates()
    msg = F.upper(F.coalesce(F.col("message"), F.lit("")))
    return (rc.withColumn("is_sc_deployed", msg.contains("SAFETY CAR DEPLOYED") & ~msg.contains("VIRTUAL"))
            .withColumn("is_vsc_deployed", msg.contains("VIRTUAL SAFETY CAR DEPLOYED"))
            .withColumn("is_red_flag", F.upper(F.coalesce(F.col("flag"), F.lit(""))) == "RED")
            .withColumn("is_penalty", msg.contains("PENALTY"))
            .withColumn("is_track_limits", msg.contains("TRACK LIMITS")))


def build_weather(lake: Lake, rounds) -> DataFrame:
    w = lake.read_rounds("bronze", "weather", rounds).drop("_source", "_ingested_at").dropDuplicates(KEY + ["session_time_s"])
    ok = (F.col("air_temp_c").between(-10, 55) & F.col("track_temp_c").between(-10, 75) &
          (F.col("humidity").isNull() | F.col("humidity").between(0, 100)))
    return w.withColumn("is_valid", F.coalesce(ok, F.lit(False)))


def build_pit_events(lake: Lake, laps: DataFrame) -> DataFrame:
    w = Window.partitionBy(*KEY, "driver").orderBy("lap_number")
    nxt = (laps.select(*KEY, "driver", "driver_number", "team", "lap_number", "stint", "compound", "tyre_life", "pit_in_time_s",
                       "pit_out_time_s", "track_status", "is_sc", "is_vsc", "lap_time_s")
           .withColumn("next_pit_out_s", F.lead("pit_out_time_s").over(w))
           .withColumn("next_compound", F.lead("compound").over(w))
           .withColumn("next_lap_time_s", F.lead("lap_time_s").over(w))
           .withColumn("next_is_sc", F.lead("is_sc").over(w))
           .withColumn("next_is_vsc", F.lead("is_vsc").over(w)))
    pits = (nxt.where(F.col("pit_in_time_s").isNotNull() & F.col("next_pit_out_s").isNotNull())
            .select(*KEY, "driver", "driver_number", "team", F.col("lap_number").alias("in_lap"), F.col("stint").alias("stint_before"),
                    F.col("compound").alias("compound_before"), F.col("tyre_life").alias("tyre_life_at_stop"),
                    F.col("next_compound").alias("compound_after"),
                    (F.col("next_pit_out_s") - F.col("pit_in_time_s")).alias("pit_lane_time_s"),
                    (F.col("lap_time_s") + F.col("next_lap_time_s")).alias("in_out_laps_time_s"),
                    (F.col("is_sc") | F.coalesce(F.col("next_is_sc"), F.lit(False))).alias("under_sc"),
                    (F.col("is_vsc") | F.coalesce(F.col("next_is_vsc"), F.lit(False))).alias("under_vsc"))
            .where(F.col("pit_lane_time_s").between(5, 120)))  # longer = garage / red flag

    if lake.exists("bronze", "jolpica_pitstops") and lake.exists("bronze", "jolpica_results"):
        codes = lake.read("bronze", "jolpica_results").select("season", "round", "driver_id", F.col("driver_code").alias("driver")).distinct()
        jp = (lake.read("bronze", "jolpica_pitstops").join(codes, ["season", "round", "driver_id"])
              .select("season", "round", "driver", F.col("lap").alias("in_lap"), F.col("duration_s").alias("jolpica_duration_s"))
              .withColumn("session", F.lit("R")))
        pits = pits.join(jp, ["season", "round", "session", "driver", "in_lap"], "left")
    else:
        pits = pits.withColumn("jolpica_duration_s", F.lit(None).cast("double"))
    if lake.exists("bronze", "openf1_pit") and lake.exists("bronze", "openf1_sessions"):
        sess = (lake.read("bronze", "openf1_sessions").select("session_key", "session_name")
                .withColumn("session", F.when(F.col("session_name") == "Race", "R").when(F.col("session_name") == "Sprint", "S")))
        op = lake.read("bronze", "openf1_pit")
        stop_col = F.col("stop_duration").cast("double") if "stop_duration" in op.columns else F.lit(None).cast("double")
        op = (op.join(sess, op["session_key"].cast("long") == sess["session_key"].cast("long")).where(F.col("session").isNotNull())
              .select(F.col("season").cast("int").alias("season"), F.col("round").cast("int").alias("round"), "session",
                      F.col("driver_number").cast("string").alias("driver_number"),
                      F.col("lap_number").cast("int").alias("in_lap"), stop_col.alias("openf1_stop_duration_s"))
              .groupBy("season", "round", "session", "driver_number", "in_lap").agg(F.max("openf1_stop_duration_s").alias("openf1_stop_duration_s")))
        pits = pits.join(op, ["season", "round", "session", "driver_number", "in_lap"], "left")
    else:
        pits = pits.withColumn("openf1_stop_duration_s", F.lit(None).cast("double"))
    return pits


def build_events(lake: Lake) -> DataFrame:
    cal = (lake.read("bronze", "calendar").groupBy("season", "round")
           .agg(F.first("event_name").alias("event_name"), F.first("official_name").alias("official_name"),
                F.first("country").alias("country"), F.first("location").alias("location"),
                F.first("event_format").alias("event_format"), F.first("event_date").alias("event_date")))
    if lake.exists("bronze", "jolpica_races"):
        races = lake.read("bronze", "jolpica_races").select("season", "round", "circuit_id")
        circ = (lake.read("bronze", "jolpica_circuits").select("circuit_id", "circuit_name", "lat", "lon")
                .dropDuplicates(["circuit_id"]))
        cal = cal.join(races, ["season", "round"], "left").join(circ, "circuit_id", "left")
    else:
        cal = cal.withColumn("circuit_id", F.lower(F.regexp_replace("location", "[^A-Za-z]", "_")))
    if lake.exists("bronze", "sessions"):
        keys = (lake.read("bronze", "sessions").groupBy("season", "round")
                .agg(F.first("circuit_key", ignorenulls=True).alias("circuit_key"),
                     F.first("circuit_short_name", ignorenulls=True).alias("circuit_short_name")))
        cal = cal.join(keys, ["season", "round"], "left")
    # circuits without a Jolpica id fall back to the location name
    return cal.withColumn("circuit_id", F.coalesce("circuit_id", F.lower(F.regexp_replace("location", "[^A-Za-z]", "_"))))


def build_results(lake: Lake) -> DataFrame | None:
    if not lake.exists("bronze", "jolpica_results"):
        return None
    r = lake.read("bronze", "jolpica_results").drop("_source", "_ingested_at")
    return (r.withColumnRenamed("driver_code", "driver")
            .withColumn("finished", F.col("status").rlike("^(Finished|\\+\\d+ Laps?|Lapped)$"))
            .withColumn("race_time_s", F.col("race_time_ms") / 1000.0))


def build_silver(cfg: Config, lake: Lake, full: bool = False) -> dict:
    rounds = lake.dirty_rounds("bronze", "silver", full)
    if rounds == []:
        log.info("silver: nothing new")
        return {"rounds": 0}
    laps = cache(build_laps(cfg, lake, rounds))
    lake.overwrite_partitions(laps, "silver", "laps", PART)
    lake.overwrite_partitions(build_track_status(lake, rounds), "silver", "track_status", PART)
    if lake.exists("bronze", "race_control"):
        lake.overwrite_partitions(build_race_control(lake, rounds), "silver", "race_control", PART)
    if lake.exists("bronze", "weather"):
        lake.overwrite_partitions(build_weather(lake, rounds), "silver", "weather", PART)
    lake.overwrite_partitions(build_pit_events(lake, laps), "silver", "pit_events", PART)
    lake.overwrite(build_events(lake), "silver", "events")
    res = build_results(lake)
    if res is not None:
        lake.overwrite(res, "silver", "results", ["season"])
    processed = rounds if rounds is not None else [
        (r["season"], r["round"]) for r in lake.read("bronze", "sessions").select("season", "round").distinct().collect()]
    lake.log_processed("silver", processed)
    n = laps.count()
    unpersist(laps)
    return {"rounds": len(processed), "laps": n}
