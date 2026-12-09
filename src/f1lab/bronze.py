"""Bronze layer: landing files -> Delta tables, partitioned by season and round (event).

Values are kept as delivered by the sources (no filtering, no derived columns); bronze only
flattens the column-oriented JSON into rows, applies types and adds lineage columns.
Incremental: only rounds with sessions landed after the last bronze run are rewritten
(dynamic partition overwrite, so re-runs are idempotent).
"""
from __future__ import annotations

import datetime as dt
import glob
import json
import logging
import os
import re

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import Config
from .ingest.calendar import load_calendar
from .storage import Lake

log = logging.getLogger(__name__)

PART = ["season", "round"]

LAP_FIELDS = {  # landing key -> (bronze column, type)
    "drv": ("driver", "string"), "dNum": ("driver_number", "string"), "team": ("team", "string"),
    "lap": ("lap_number", "int"), "time": ("lap_time_s", "double"), "s1": ("sector1_s", "double"),
    "s2": ("sector2_s", "double"), "s3": ("sector3_s", "double"), "sesT": ("session_time_s", "double"),
    "lST": ("lap_start_time_s", "double"), "lSD": ("lap_start_date", "timestamp"),
    "s1T": ("sector1_session_time_s", "double"), "s2T": ("sector2_session_time_s", "double"),
    "s3T": ("sector3_session_time_s", "double"), "pin": ("pit_in_time_s", "double"),
    "pout": ("pit_out_time_s", "double"), "compound": ("compound_raw", "string"), "stint": ("stint", "int"),
    "life": ("tyre_life", "int"), "fresh": ("fresh_tyre", "boolean"), "pos": ("position", "int"),
    "status": ("track_status", "string"), "pb": ("is_personal_best", "boolean"),
    "vi1": ("speed_i1", "double"), "vi2": ("speed_i2", "double"), "vfl": ("speed_fl", "double"),
    "vst": ("speed_st", "double"), "del": ("deleted", "boolean"), "delR": ("deleted_reason", "string"),
    "ff1G": ("fastf1_generated", "boolean"), "iacc": ("is_accurate", "boolean"),
    "wT": ("weather_time_s", "double"), "wAT": ("air_temp_c", "double"), "wH": ("humidity", "double"),
    "wP": ("pressure_mbar", "double"), "wR": ("rainfall", "boolean"), "wTT": ("track_temp_c", "double"),
    "wWD": ("wind_direction", "double"), "wWS": ("wind_speed", "double"),
}
WEATHER_FIELDS = {k: LAP_FIELDS[k] for k in ("wT", "wAT", "wH", "wP", "wR", "wTT", "wWD", "wWS")}
WEATHER_FIELDS = {**WEATHER_FIELDS, "wT": ("session_time_s", "double")}
RCM_FIELDS = {"time": ("time_utc", "timestamp"), "cat": ("category", "string"), "msg": ("message", "string"),
              "status": ("status", "string"), "flag": ("flag", "string"), "scope": ("scope", "string"),
              "sector": ("sector", "int"), "dNum": ("driver_number", "string"), "lap": ("lap", "int")}
TEL_FIELDS = {"time": ("time_s", "double"), "distance": ("distance_m", "double"), "rel_distance": ("rel_distance", "double"),
              "speed": ("speed", "double"), "rpm": ("rpm", "double"), "gear": ("gear", "int"),
              "throttle": ("throttle", "double"), "brake": ("brake", "double"), "drs": ("drs", "int"),
              "x": ("x", "double"), "y": ("y", "double"), "z": ("z", "double"),
              "DriverAhead": ("driver_ahead", "string"), "DistanceToDriverAhead": ("distance_to_driver_ahead", "double")}


# --------------------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------------------
_SPARK_TYPES = {"string": T.StringType(), "double": T.DoubleType(), "int": T.IntegerType(),
                "boolean": T.BooleanType(), "timestamp": T.TimestampType()}
_FILE_RE = re.compile(r"season=(\d+)/round=(\d+)/session=([A-Z0-9]+)(?:/driver=([^/]+)/lap=(\d+)\.json)?")
_NULLS = {None, "None", "nan", "NaN", "", "NaT"}


def _convert(values: list, typ: str) -> pd.Series:
    s = pd.Series([None if (v in _NULLS if not isinstance(v, (list, dict)) else False) else v for v in values], dtype=object)
    if typ == "double":
        return pd.to_numeric(s, errors="coerce").astype("float64")
    if typ == "int":
        return pd.to_numeric(s, errors="coerce").round().astype("Int32")
    if typ == "boolean":
        return s.map(lambda v: None if v is None else (v if isinstance(v, bool) else str(v).lower() in ("true", "1"))).astype("boolean")
    if typ == "timestamp":
        return pd.to_datetime(s.map(lambda v: None if v is None else str(v)[:26]), errors="coerce", format="mixed")
    return s.map(lambda v: None if v is None else str(v))


def parse_columnar_file(path: str, fields: dict, wrapper: str | None = None) -> pd.DataFrame:
    """One landing JSON file (dict of parallel arrays) -> typed rows, plus the partition keys from its path."""
    with open(path) as f:
        doc = json.load(f)
    if wrapper:
        doc = doc.get(wrapper) or {}
    n = max((len(v) for v in doc.values() if isinstance(v, list)), default=0)
    cols = {}
    for key, (name, typ) in fields.items():
        v = doc.get(key)
        cols[name] = _convert(v if isinstance(v, list) and len(v) == n else [None] * n, typ)
    df = pd.DataFrame(cols)
    m = _FILE_RE.search(path.replace(os.sep, "/"))
    df.insert(0, "season", int(m.group(1)))
    df.insert(1, "round", int(m.group(2)))
    df.insert(2, "session", m.group(3))
    if m.group(4):
        df.insert(3, "driver", m.group(4))
        df.insert(4, "lap_number", int(m.group(5)))
        df.insert(5, "sample_idx", np.arange(n, dtype=np.int32))
    return df


def _read_columnar(lake: Lake, paths: list[str], fields: dict, wrapper: str | None = None,
                   per_lap: bool = False, files_per_task: int = 40) -> DataFrame:
    """Parse many small column-oriented JSON files in parallel with mapInPandas.

    (Spark's JSON reader is very slow on documents made of thousands of parallel arrays.)"""
    keys = [T.StructField("season", T.IntegerType()), T.StructField("round", T.IntegerType()), T.StructField("session", T.StringType())]
    if per_lap:
        keys += [T.StructField("driver", T.StringType()), T.StructField("lap_number", T.IntegerType()),
                 T.StructField("sample_idx", T.IntegerType())]
    schema = T.StructType(keys + [T.StructField(n, _SPARK_TYPES[t]) for n, t in fields.values()])
    names = [f.name for f in schema.fields]

    def parse(batches):
        for pdf in batches:
            frames = [parse_columnar_file(p, fields, wrapper) for p in pdf["path"]]
            frames = [f for f in frames if len(f)]
            if frames:
                yield pd.concat(frames, ignore_index=True)[names]

    n_tasks = max(1, min(len(paths) // files_per_task + 1, 2000))
    files = lake.spark.createDataFrame([(p,) for p in paths], "path string").repartition(n_tasks)
    return files.mapInPandas(parse, schema)


def _with_lineage(df: DataFrame, source: str) -> DataFrame:
    return df.withColumn("_source", F.lit(source)).withColumn("_ingested_at", F.current_timestamp())


_PART_RE = re.compile(r"season=(\d+)/round=(\d+)/session=([A-Z0-9]+)")


def _landed_sessions(root: str) -> pd.DataFrame:
    rows = []
    for marker in glob.glob(os.path.join(root, "season=*", "round=*", "session=*", "_SUCCESS")):
        m = _PART_RE.search(marker)
        with open(marker) as f:
            meta = json.load(f)
        rows.append({"season": int(m.group(1)), "round": int(m.group(2)), "session": m.group(3),
                     "dir": os.path.dirname(marker), "landed_at": pd.Timestamp(meta["ingested_at"]), **{
                         k: meta.get(k) for k in ("source", "event_name", "session_name", "date_utc")}})
    return pd.DataFrame(rows)


def _rounds_to_process(lake: Lake, landed: pd.DataFrame, layer: str, full: bool) -> list[tuple[int, int]]:
    if landed.empty:
        return []
    latest = landed.groupby(["season", "round"])["landed_at"].max().reset_index()
    if not full and lake.exists("ops", "processing_log"):
        done = (lake.read("ops", "processing_log").where(F.col("layer") == layer)
                .groupBy("season", "round").agg(F.max("processed_at").alias("processed_at")).toPandas())
        if not done.empty:
            done["processed_at"] = pd.to_datetime(done["processed_at"], utc=True)
            latest = latest.merge(done, on=["season", "round"], how="left")
            latest = latest[latest["processed_at"].isna() | (latest["landed_at"] > latest["processed_at"])]
    return sorted((int(s), int(r)) for s, r in zip(latest["season"], latest["round"]))


# --------------------------------------------------------------------------------------
# timing tables
# --------------------------------------------------------------------------------------
def _build_timing(cfg: Config, lake: Lake, full: bool) -> list[tuple[int, int]]:
    base = os.path.join(cfg.landing_root, "timing")
    landed = _landed_sessions(base)
    rounds = _rounds_to_process(lake, landed, "bronze", full)
    if not rounds:
        log.info("bronze timing: nothing new")
        return []
    sel = landed[landed.apply(lambda r: (r["season"], r["round"]) in set(rounds), axis=1)]
    log.info("bronze timing: %d rounds, %d sessions", len(rounds), len(sel))
    spark = lake.spark

    def files(name: str) -> list[str]:
        return [p for p in (os.path.join(d, name) for d in sel["dir"]) if os.path.exists(p)]

    laps = _read_columnar(lake, files("laps.json"), LAP_FIELDS, files_per_task=4)
    lake.overwrite_partitions(_with_lineage(laps, "timing"), "bronze", "laps", PART)

    weather_paths = files("weather.json")
    if weather_paths:
        w = _read_columnar(lake, weather_paths, WEATHER_FIELDS, files_per_task=8)
        lake.overwrite_partitions(_with_lineage(w, "timing"), "bronze", "weather", PART)
    rcm_paths = files("rcm.json")
    if rcm_paths:
        rc = _read_columnar(lake, rcm_paths, RCM_FIELDS, files_per_task=8)
        lake.overwrite_partitions(_with_lineage(rc, "timing"), "bronze", "race_control", PART)

    # small per-session documents are flattened in Python
    sessions, status, drivers, corners = [], [], [], []
    for _, s in sel.iterrows():
        key = {"season": int(s["season"]), "round": int(s["round"]), "session": s["session"]}
        info_path = os.path.join(s["dir"], "session_info.json")
        info = json.load(open(info_path)) if os.path.exists(info_path) else {}
        meeting = (info.get("session_info") or {}).get("Meeting") or {}
        sessions.append({**key, "event_name": s["event_name"], "session_name": s["session_name"],
                         "session_date_utc": s["date_utc"], "source": s["source"], "landed_at": str(s["landed_at"]),
                         "t0_date": info.get("t0_date"), "session_start_time_s": info.get("session_start_time"),
                         "total_laps": info.get("total_laps"), "circuit_key": (meeting.get("Circuit") or {}).get("Key"),
                         "circuit_short_name": (meeting.get("Circuit") or {}).get("ShortName"),
                         "location": meeting.get("Location")})
        ts = info.get("track_status") or {}
        for t, st, msg in zip(ts.get("Time", []), ts.get("Status", []), ts.get("Message", [])):
            status.append({**key, "session_time_s": float(t), "status": str(st), "message": msg})
        dpath = os.path.join(s["dir"], "drivers.json")
        if os.path.exists(dpath):
            for d in json.load(open(dpath)).get("drivers", []):
                drivers.append({**key, "driver": d.get("driver"), "driver_number": str(d.get("dn")), "team": d.get("team"),
                                "first_name": d.get("fn"), "last_name": d.get("ln"), "team_color": d.get("tc")})
        cpath = os.path.join(s["dir"], "corners.json")
        if os.path.exists(cpath):
            c = json.load(open(cpath))
            for i, n in enumerate(c.get("CornerNumber", [])):
                corners.append({**key, "corner_number": int(n), "x": c["X"][i], "y": c["Y"][i],
                                "angle": c.get("Angle", [None] * 99)[i], "distance_m": c.get("Distance", [None] * 99)[i],
                                "rotation": float(c.get("Rotation") or 0.0)})

    def to_spark(rows: list[dict], schema: str) -> DataFrame:
        return spark.createDataFrame(pd.DataFrame(rows, columns=[c.split()[0] for c in schema.split(",")]) if rows else
                                     pd.DataFrame(columns=[c.split()[0].strip() for c in schema.split(",")]), schema)

    lake.overwrite_partitions(_with_lineage(to_spark(sessions,
        "season int, round int, session string, event_name string, session_name string, session_date_utc string, "
        "source string, landed_at string, t0_date string, session_start_time_s double, total_laps double, "
        "circuit_key long, circuit_short_name string, location string"), "timing"), "bronze", "sessions", PART)
    lake.overwrite_partitions(_with_lineage(to_spark(status,
        "season int, round int, session string, session_time_s double, status string, message string"), "timing"),
        "bronze", "track_status", PART)
    if drivers:
        lake.overwrite_partitions(_with_lineage(to_spark(drivers,
            "season int, round int, session string, driver string, driver_number string, team string, "
            "first_name string, last_name string, team_color string"), "timing"), "bronze", "drivers", PART)
    if corners:
        lake.overwrite_partitions(_with_lineage(to_spark(corners,
            "season int, round int, session string, corner_number int, x double, y double, angle double, "
            "distance_m double, rotation double"), "timing"), "bronze", "corners", PART)
    lake.log_processed("bronze", rounds)
    return rounds


def _build_telemetry(cfg: Config, lake: Lake, full: bool) -> list[tuple[int, int]]:
    base = os.path.join(cfg.landing_root, "telemetry")
    landed = _landed_sessions(base)
    rounds = _rounds_to_process(lake, landed, "bronze_telemetry", full)
    if not rounds:
        log.info("bronze telemetry: nothing new")
        return []
    sel = landed[landed.apply(lambda r: (r["season"], r["round"]) in set(rounds), axis=1)]
    paths = sorted(p for d in sel["dir"] for p in glob.glob(os.path.join(d, "driver=*", "lap=*.json")))
    log.info("bronze telemetry: %d rounds, %d sessions, %d lap files", len(rounds), len(sel), len(paths))
    # each file is {"tel": {channel: [values...]}}
    tel = _read_columnar(lake, paths, TEL_FIELDS, wrapper="tel", per_lap=True, files_per_task=60)
    lake.overwrite_partitions(_with_lineage(tel, "timing"), "bronze", "telemetry", PART)
    lake.log_processed("bronze_telemetry", rounds)
    return rounds


# --------------------------------------------------------------------------------------
# Jolpica & OpenF1 (small: rebuilt fully, partitioned by season)
# --------------------------------------------------------------------------------------
def _ms(s: str | None) -> float | None:
    if not s:
        return None
    try:
        if ":" in s:
            m, sec = s.split(":", 1)
            return int(m) * 60 + float(sec)
        return float(s)
    except ValueError:
        return None


def _jolpica_frames(cfg: Config) -> dict[str, pd.DataFrame]:
    out: dict[str, list] = {k: [] for k in ("races", "results", "qualifying", "sprint_results", "pitstops",
                                            "circuits", "drivers", "constructors")}
    root = os.path.join(cfg.landing_root, "jolpica")
    for season_dir in sorted(glob.glob(os.path.join(root, "season=*"))):
        season = int(season_dir.split("=")[-1])
        if season not in cfg.seasons:
            continue

        def pages(name):
            p = os.path.join(season_dir, f"{name}.json")
            return json.load(open(p))["pages"] if os.path.exists(p) else []

        for pg in pages("races"):
            for r in pg["MRData"]["RaceTable"]["Races"]:
                out["races"].append({"season": season, "round": int(r["round"]), "race_name": r["raceName"],
                                     "circuit_id": r["Circuit"]["circuitId"], "date": r["date"], "time": r.get("time"),
                                     "sprint_date": (r.get("Sprint") or {}).get("date"), "url": r.get("url")})
        for res_name, key, target in [("results", "Results", "results"), ("sprint", "SprintResults", "sprint_results")]:
            for pg in pages(res_name):
                for r in pg["MRData"]["RaceTable"]["Races"]:
                    for x in r.get(key, []):
                        fl = x.get("FastestLap") or {}
                        out[target].append({
                            "season": season, "round": int(r["round"]), "circuit_id": r["Circuit"]["circuitId"],
                            "driver_id": x["Driver"]["driverId"], "driver_code": x["Driver"].get("code"),
                            "driver_number": x.get("number"), "constructor_id": x["Constructor"]["constructorId"],
                            "constructor_name": x["Constructor"]["name"], "grid": int(x.get("grid") or 0),
                            "position": int(x["position"]), "position_text": x.get("positionText"),
                            "points": float(x.get("points") or 0), "laps": int(x.get("laps") or 0),
                            "status": x.get("status"), "race_time_ms": float((x.get("Time") or {}).get("millis") or "nan"),
                            "fastest_lap_rank": int(fl["rank"]) if fl.get("rank") else None,
                            "fastest_lap": int(fl["lap"]) if fl.get("lap") else None,
                            "fastest_lap_time_s": _ms((fl.get("Time") or {}).get("time"))})
        for pg in pages("qualifying"):
            for r in pg["MRData"]["RaceTable"]["Races"]:
                for x in r.get("QualifyingResults", []):
                    out["qualifying"].append({
                        "season": season, "round": int(r["round"]), "driver_id": x["Driver"]["driverId"],
                        "driver_code": x["Driver"].get("code"), "constructor_id": x["Constructor"]["constructorId"],
                        "position": int(x["position"]), "q1_s": _ms(x.get("Q1")), "q2_s": _ms(x.get("Q2")), "q3_s": _ms(x.get("Q3"))})
        for pg in pages("circuits"):
            for c in pg["MRData"]["CircuitTable"]["Circuits"]:
                out["circuits"].append({"season": season, "circuit_id": c["circuitId"], "circuit_name": c["circuitName"],
                                        "lat": float(c["Location"]["lat"]), "lon": float(c["Location"]["long"]),
                                        "locality": c["Location"]["locality"], "country": c["Location"]["country"]})
        for pg in pages("drivers"):
            for d in pg["MRData"]["DriverTable"]["Drivers"]:
                out["drivers"].append({"season": season, "driver_id": d["driverId"], "code": d.get("code"),
                                       "permanent_number": d.get("permanentNumber"), "given_name": d["givenName"],
                                       "family_name": d["familyName"], "nationality": d.get("nationality"),
                                       "date_of_birth": d.get("dateOfBirth")})
        for pg in pages("constructors"):
            for c in pg["MRData"]["ConstructorTable"]["Constructors"]:
                out["constructors"].append({"season": season, "constructor_id": c["constructorId"], "name": c["name"],
                                            "nationality": c.get("nationality")})
        for p in sorted(glob.glob(os.path.join(season_dir, "pitstops", "round=*.json"))):
            for pg in json.load(open(p))["pages"]:
                for r in pg["MRData"]["RaceTable"]["Races"]:
                    for x in r.get("PitStops", []):
                        out["pitstops"].append({"season": season, "round": int(r["round"]), "driver_id": x["driverId"],
                                                "stop": int(x["stop"]), "lap": int(x["lap"]), "time_of_day": x.get("time"),
                                                "duration_s": _ms(x.get("duration"))})
    return {k: pd.DataFrame(v) for k, v in out.items()}


def _openf1_frames(cfg: Config) -> dict[str, pd.DataFrame]:
    root = os.path.join(cfg.landing_root, "openf1")
    cal = pd.DataFrame(load_calendar(cfg))
    frames: dict[str, list[pd.DataFrame]] = {}
    for season_dir in sorted(glob.glob(os.path.join(root, "season=*"))):
        season = int(season_dir.split("=")[-1])
        if season not in cfg.seasons:
            continue
        meetings = pd.DataFrame(json.load(open(os.path.join(season_dir, "meetings.json"))))
        sessions = pd.DataFrame(json.load(open(os.path.join(season_dir, "sessions.json"))))
        # map meeting -> calendar round by date proximity (names differ across sources)
        cs = cal[cal["season"] == season].copy()
        cs["event_ts"] = pd.to_datetime(cs["event_date"], utc=True)
        round_of = {}
        for _, m in meetings.iterrows():
            ts = pd.to_datetime(m["date_start"], utc=True)
            if cs.empty:
                continue
            diff = (cs["event_ts"] - ts).abs()
            if diff.min() <= pd.Timedelta(days=5):
                round_of[m["meeting_key"]] = int(cs.loc[diff.idxmin(), "round"])
        sessions["round"] = sessions["meeting_key"].map(round_of)
        sessions["season"] = season
        frames.setdefault("openf1_sessions", []).append(sessions)
        for mdir in glob.glob(os.path.join(season_dir, "meeting=*")):
            mk = int(mdir.split("=")[-1])
            if mk not in round_of:
                continue
            for ep_file in glob.glob(os.path.join(mdir, "*.json")):
                ep = os.path.basename(ep_file)[:-5]
                data = json.load(open(ep_file))
                if not data:
                    continue
                df = pd.DataFrame(data)
                df["season"], df["round"] = season, round_of[mk]
                frames.setdefault(f"openf1_{ep}", []).append(df)
    return {k: pd.concat(v, ignore_index=True) for k, v in frames.items()}


def _pdf_to_spark(lake: Lake, pdf: pd.DataFrame) -> DataFrame:
    pdf = pdf.copy()
    for c in pdf.columns:
        if pdf[c].dtype == object:
            pdf[c] = pdf[c].map(lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else
                                (json.dumps(v) if isinstance(v, (list, dict)) else str(v)))
    for c in ("season", "round"):
        if c in pdf:
            pdf[c] = pdf[c].astype("Int64").astype("int32") if pdf[c].notna().all() else pdf[c].astype("Int64")
    return lake.spark.createDataFrame(pdf)


def _build_reference(cfg: Config, lake: Lake) -> None:
    cal_rows = []
    for ev in load_calendar(cfg):
        for s in ev["sessions"]:
            cal_rows.append({k: ev[k] for k in ("season", "round", "event_name", "official_name", "country", "location",
                                                 "event_format", "event_date")} | {"session": s["code"], "session_name": s["name"],
                                                                                   "session_date_utc": s["date_utc"]})
    if cal_rows:
        lake.overwrite(_with_lineage(_pdf_to_spark(lake, pd.DataFrame(cal_rows)), "calendar"), "bronze", "calendar", ["season"])
    for name, pdf in _jolpica_frames(cfg).items():
        if pdf.empty:
            continue
        part = ["season"]
        lake.overwrite(_with_lineage(_pdf_to_spark(lake, pdf), "jolpica"), "bronze", f"jolpica_{name}", part)
    for name, pdf in _openf1_frames(cfg).items():
        if pdf.empty:
            continue
        pdf = pdf[pdf["round"].notna()] if "round" in pdf else pdf
        lake.overwrite(_with_lineage(_pdf_to_spark(lake, pdf), "openf1"), "bronze", name, ["season"])
    log.info("bronze reference tables (jolpica, openf1) rebuilt")


def build_bronze(cfg: Config, lake: Lake, full: bool = False) -> dict:
    rounds = _build_timing(cfg, lake, full)
    tel_rounds = _build_telemetry(cfg, lake, full)
    _build_reference(cfg, lake)
    return {"timing_rounds": len(rounds), "telemetry_rounds": len(tel_rounds)}
