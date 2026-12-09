"""Timing + telemetry ingestion into the landing zone.

Two interchangeable producers write the same *landing contract* (column-oriented JSON,
the format of the TracingInsights archives, which are themselves FastF1 extracts):

    {landing}/timing/season=YYYY/round=RR/session=XX/
        laps.json  weather.json  rcm.json  session_info.json  drivers.json  corners.json  _SUCCESS
    {landing}/telemetry/season=YYYY/round=RR/session=XX/driver=DRV/lap=N.json   (+ _SUCCESS per session)

* ``FastF1Source``     – live F1 timing through FastF1 (needs F1_USERNAME / F1_PASSWORD since 2026).
* ``TracingInsightsSource`` – pre-extracted public archives on GitHub (no auth).

Ingestion is incremental: a session with a ``_SUCCESS`` marker is skipped, sessions that have
not finished yet (+ availability delay) are not attempted, and every request is retried.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os
import shutil
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

import numpy as np
import pandas as pd

from ..config import Config
from ..http import NotFound, RateLimitedClient
from .calendar import load_calendar

log = logging.getLogger(__name__)

LAP_FILES = {  # landing name -> TracingInsights name, required?
    "laps.json": ("session_laptimes.json", True),
    "session_info.json": ("session_info.json", False),
    "weather.json": ("weather.json", False),
    "rcm.json": ("rcm.json", False),
    "drivers.json": ("drivers.json", False),
    "corners.json": ("corners.json", False),
}


@dataclass(frozen=True)
class SessionRef:
    season: int
    round: int
    event_name: str
    session_code: str
    session_name: str
    date_utc: str | None

    @property
    def rel(self) -> str:
        return f"season={self.season}/round={self.round:02d}/session={self.session_code}"


def timing_dir(cfg: Config, ref: SessionRef) -> str:
    return os.path.join(cfg.landing_root, "timing", ref.rel)


def telemetry_dir(cfg: Config, ref: SessionRef) -> str:
    return os.path.join(cfg.landing_root, "telemetry", ref.rel)


def _write_json(path: str, obj) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, default=_json_default)
    os.replace(tmp, path)


def _write_bytes(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if np.isnan(o) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (pd.Timestamp, dt.datetime)):
        return o.isoformat()
    if isinstance(o, pd.Timedelta):
        return o.total_seconds()
    return str(o)


def _mark_success(directory: str, meta: dict) -> None:
    _write_json(os.path.join(directory, "_SUCCESS"), {**meta, "ingested_at": dt.datetime.now(dt.timezone.utc).isoformat()})


def _in_scope(value, allowed) -> bool:
    return not allowed or value in allowed


def plan_sessions(cfg: Config, telemetry: bool = False) -> list[SessionRef]:
    """Sessions in scope that are finished (plus the availability delay)."""
    delay = dt.timedelta(hours=float(cfg.get("timing.availability_delay_hours", 6)) + 3)
    now = dt.datetime.now(dt.timezone.utc)
    seasons = cfg.get("telemetry.seasons") if telemetry else cfg.seasons
    events = cfg.get("telemetry.events") if telemetry else cfg.events
    sessions = cfg.get("telemetry.sessions") if telemetry else cfg.sessions
    refs = []
    for ev in load_calendar(cfg):
        if int(ev["season"]) not in [int(s) for s in seasons] or not _in_scope(ev["event_name"], events):
            continue
        if telemetry and int(ev["season"]) not in cfg.seasons:
            continue
        for s in ev["sessions"]:
            if s["code"] not in sessions:
                continue
            if s["date_utc"] and pd.Timestamp(s["date_utc"]).to_pydatetime() + delay > now:
                continue
            refs.append(SessionRef(int(ev["season"]), int(ev["round"]), ev["event_name"], s["code"], s["name"], s["date_utc"]))
    return refs


# --------------------------------------------------------------------------------------
# TracingInsights archive source
# --------------------------------------------------------------------------------------
class TracingInsightsSource:
    name = "tracinginsights"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.base = cfg.get("timing.tracinginsights_base")
        self.client = RateLimitedClient(0.0)

    # the archive sometimes names a session differently from FastF1 (2021 sprints, 2023 shootouts)
    ALIASES = {"Sprint": ["Sprint Qualifying"], "Sprint Qualifying": ["Sprint Shootout"],
               "Sprint Shootout": ["Sprint Qualifying"]}

    def _url(self, ref: SessionRef, *parts: str, session_name: str | None = None) -> str:
        path = "/".join(urllib.parse.quote(p) for p in (ref.event_name, session_name or ref.session_name, *parts))
        return f"{self.base}/{ref.season}/main/{path}"

    def fetch_session(self, ref: SessionRef, out_dir: str) -> dict:
        for name in [ref.session_name, *self.ALIASES.get(ref.session_name, [])]:
            try:
                laps = self.client.get_bytes(self._url(ref, "session_laptimes.json", session_name=name))
                break
            except NotFound:
                continue
        else:
            raise NotFound(self._url(ref, "session_laptimes.json"))
        _write_bytes(os.path.join(out_dir, "laps.json"), laps)
        n = 1
        for landing_name, (remote, required) in LAP_FILES.items():
            if landing_name == "laps.json":
                continue
            try:
                data = self.client.get_bytes(self._url(ref, remote, session_name=name))
            except NotFound:
                if required:
                    raise
                continue
            _write_bytes(os.path.join(out_dir, landing_name), data)
            n += 1
        return {"files": n, "remote_session_name": name}

    def fetch_telemetry(self, ref: SessionRef, laps: list[tuple[str, int]], out_dir: str, workers: int,
                        remote_session_name: str | None = None) -> dict:
        todo = [(d, l) for d, l in laps if not os.path.exists(os.path.join(out_dir, f"driver={d}", f"lap={l}.json"))]
        missing = 0

        def one(drv_lap):
            d, l = drv_lap
            try:
                data = self.client.get_bytes(self._url(ref, d, f"{l}_tel.json", session_name=remote_session_name))
            except NotFound:
                return False
            _write_bytes(os.path.join(out_dir, f"driver={d}", f"lap={l}.json"), data)
            return True

        with ThreadPoolExecutor(max_workers=workers) as pool:
            for ok in pool.map(one, todo):
                missing += 0 if ok else 1
        return {"laps": len(laps), "downloaded": len(todo) - missing, "missing": missing}


# --------------------------------------------------------------------------------------
# FastF1 live-timing source (writes the same contract)
# --------------------------------------------------------------------------------------
def _sec(v):
    if v is None or (isinstance(v, float) and np.isnan(v)) or pd.isna(v):
        return None
    if isinstance(v, pd.Timedelta):
        return v.total_seconds()
    return v


class FastF1Source:
    name = "fastf1"

    LAP_MAP = {  # TracingInsights key -> FastF1 Laps column
        "time": "LapTime", "lap": "LapNumber", "compound": "Compound", "stint": "Stint",
        "s1": "Sector1Time", "s2": "Sector2Time", "s3": "Sector3Time", "life": "TyreLife",
        "pos": "Position", "status": "TrackStatus", "pb": "IsPersonalBest", "sesT": "Time",
        "drv": "Driver", "dNum": "DriverNumber", "pout": "PitOutTime", "pin": "PitInTime",
        "s1T": "Sector1SessionTime", "s2T": "Sector2SessionTime", "s3T": "Sector3SessionTime",
        "vi1": "SpeedI1", "vi2": "SpeedI2", "vfl": "SpeedFL", "vst": "SpeedST", "fresh": "FreshTyre",
        "team": "Team", "lST": "LapStartTime", "lSD": "LapStartDate", "del": "Deleted",
        "delR": "DeletedReason", "ff1G": "FastF1Generated", "iacc": "IsAccurate",
    }
    WEATHER_MAP = {"wT": "Time", "wAT": "AirTemp", "wH": "Humidity", "wP": "Pressure", "wR": "Rainfall",
                   "wTT": "TrackTemp", "wWD": "WindDirection", "wWS": "WindSpeed"}

    def __init__(self, cfg: Config):
        import fastf1

        self.fastf1 = fastf1
        cache = cfg._resolve(cfg.get("timing.fastf1_cache"))
        os.makedirs(cache, exist_ok=True)
        fastf1.Cache.enable_cache(cache)
        fastf1.set_log_level("WARNING")
        self._loaded: dict = {}

    @staticmethod
    def available() -> bool:
        return bool(os.environ.get("F1_USERNAME") and os.environ.get("F1_PASSWORD"))

    def _session(self, ref: SessionRef, telemetry: bool):
        key = (ref, telemetry)
        if key not in self._loaded:
            s = self.fastf1.get_session(ref.season, ref.round, ref.session_name)
            s.load(laps=True, telemetry=telemetry, weather=True, messages=True)
            if s.laps is None or len(s.laps) == 0:
                raise RuntimeError(f"FastF1 returned no laps for {ref}")
            self._loaded = {key: s}
        return self._loaded[key]

    def fetch_session(self, ref: SessionRef, out_dir: str) -> dict:
        s = self._session(ref, telemetry=False)
        laps = s.laps.copy()
        weather = laps.get_weather_data().reset_index(drop=True)
        lap_cols = {k: [_sec(v) for v in laps[c]] if c in laps else [None] * len(laps) for k, c in self.LAP_MAP.items()}
        for k, c in self.WEATHER_MAP.items():
            lap_cols[k] = [_sec(v) for v in weather[c]] if c in weather else [None] * len(laps)
        _write_json(os.path.join(out_dir, "laps.json"), lap_cols)

        w = s.weather_data
        _write_json(os.path.join(out_dir, "weather.json"), {k: [_sec(v) for v in w[c]] for k, c in self.WEATHER_MAP.items()})
        rcm = s.race_control_messages
        _write_json(os.path.join(out_dir, "rcm.json"), {
            "time": [str(v) for v in rcm["Time"]], "cat": list(rcm["Category"]), "msg": list(rcm["Message"]),
            "status": list(rcm.get("Status", [None] * len(rcm))), "flag": list(rcm["Flag"]),
            "scope": list(rcm["Scope"]), "sector": list(rcm["Sector"]), "dNum": list(rcm["RacingNumber"]),
            "lap": list(rcm["Lap"])})
        ts = s.track_status
        _write_json(os.path.join(out_dir, "session_info.json"), {
            "t0_date": str(s.t0_date), "session_start_time": _sec(s.session_start_time),
            "total_laps": getattr(s, "total_laps", None),
            "track_status": {"Time": [_sec(v) for v in ts["Time"]], "Status": list(ts["Status"]), "Message": list(ts["Message"])},
            "session_status": {"Time": [_sec(v) for v in s.session_status["Time"]], "Status": list(s.session_status["Status"])},
        })
        r = s.results
        _write_json(os.path.join(out_dir, "drivers.json"), {"drivers": [
            {"driver": a, "team": t, "dn": n, "fn": fn, "ln": ln, "tc": tc}
            for a, t, n, fn, ln, tc in zip(r["Abbreviation"], r["TeamName"], r["DriverNumber"], r["FirstName"], r["LastName"], r["TeamColor"])]})
        try:
            ci = s.get_circuit_info()
            c = ci.corners
            _write_json(os.path.join(out_dir, "corners.json"), {
                "CornerNumber": list(c["Number"]), "X": list(c["X"]), "Y": list(c["Y"]), "Angle": list(c["Angle"]),
                "Distance": list(c["Distance"]), "Rotation": ci.rotation})
        except Exception:  # circuit info is optional
            pass
        return {"files": 6}

    def fetch_telemetry(self, ref: SessionRef, laps_wanted, out_dir: str, workers: int, **_) -> dict:
        s = self._session(ref, telemetry=True)
        n = missing = 0
        for i in range(len(s.laps)):
            lap = s.laps.iloc[i]  # a fastf1.core.Lap
            if pd.isna(lap["LapNumber"]):
                continue
            path = os.path.join(out_dir, f"driver={lap['Driver']}", f"lap={int(lap['LapNumber'])}.json")
            if os.path.exists(path):
                continue
            try:
                tel = lap.get_telemetry()
            except Exception:
                missing += 1
                continue
            t = (tel["Time"].dt.total_seconds()).tolist()
            _write_json(path, {"tel": {
                "time": t, "rpm": tel["RPM"].tolist(), "speed": tel["Speed"].tolist(), "gear": tel["nGear"].tolist(),
                "throttle": tel["Throttle"].tolist(), "brake": tel["Brake"].astype(int).tolist(), "drs": tel["DRS"].tolist(),
                "distance": tel["Distance"].tolist(), "rel_distance": tel["RelativeDistance"].tolist(),
                "x": tel["X"].tolist(), "y": tel["Y"].tolist(), "z": tel["Z"].tolist(),
                "DriverAhead": tel["DriverAhead"].tolist(), "DistanceToDriverAhead": tel["DistanceToDriverAhead"].tolist(),
            }})
            n += 1
        return {"downloaded": n, "missing": missing}


def get_source(cfg: Config):
    choice = cfg.get("timing.source", "auto")
    if choice == "fastf1" or (choice == "auto" and FastF1Source.available()):
        return FastF1Source(cfg)
    return TracingInsightsSource(cfg)


# --------------------------------------------------------------------------------------
# entry points
# --------------------------------------------------------------------------------------
def _read_lap_keys(laps_path: str) -> list[tuple[str, int]]:
    with open(laps_path) as f:
        d = json.load(f)
    out = set()
    for drv, lap in zip(d.get("drv", []), d.get("lap", [])):
        if drv in (None, "None") or lap in (None, "None"):
            continue
        out.add((str(drv), int(float(lap))))
    return sorted(out)


def ingest_timing(cfg: Config, force: bool = False) -> dict:
    source = get_source(cfg)
    fallback = TracingInsightsSource(cfg) if source.name != "tracinginsights" else None
    refs = plan_sessions(cfg)
    todo = [r for r in refs if force or not os.path.exists(os.path.join(timing_dir(cfg, r), "_SUCCESS"))]
    log.info("timing: %d sessions in scope, %d to ingest (source=%s)", len(refs), len(todo), source.name)
    stats = {"ok": 0, "failed": 0, "missing": 0}

    def run(ref: SessionRef):
        out = timing_dir(cfg, ref)
        tmp = out + ".partial"
        shutil.rmtree(tmp, ignore_errors=True)
        used = source
        info: dict = {}
        try:
            info = source.fetch_session(ref, tmp) or {}
        except NotFound:
            return ref, "missing", None
        except Exception as exc:
            if fallback is None:
                raise
            log.warning("%s failed for %s (%s); using TracingInsights", source.name, ref.rel, exc)
            used = fallback
            info = fallback.fetch_session(ref, tmp) or {}
        _mark_success(tmp, {"source": used.name, "event_name": ref.event_name, "session_name": ref.session_name,
                            "remote_session_name": info.get("remote_session_name"), "date_utc": ref.date_utc})
        shutil.rmtree(out, ignore_errors=True)
        os.replace(tmp, out)
        return ref, "ok", used.name

    workers = 1 if source.name == "fastf1" else int(cfg.get("timing.max_workers", 16))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(run, r) for r in todo]
        for fut in as_completed(futures):
            try:
                ref, status, used = fut.result()
                stats[status] += 1
                if status == "missing":
                    log.info("not available (yet): %s %s", ref.event_name, ref.rel)
            except Exception as exc:
                stats["failed"] += 1
                log.error("timing ingestion failed: %s", exc)
    log.info("timing ingestion done: %s", stats)
    return stats


def ingest_telemetry(cfg: Config, force: bool = False) -> dict:
    if not cfg.get("telemetry.enabled", True):
        return {}
    source = get_source(cfg)
    workers = int(cfg.get("timing.max_workers", 16))
    refs = [r for r in plan_sessions(cfg, telemetry=True) if os.path.exists(os.path.join(timing_dir(cfg, r), "_SUCCESS"))]
    todo = [r for r in refs if force or not os.path.exists(os.path.join(telemetry_dir(cfg, r), "_SUCCESS"))]
    log.info("telemetry: %d sessions in scope, %d to ingest", len(refs), len(todo))
    totals = {"sessions": 0, "downloaded": 0, "missing": 0}
    for ref in todo:
        laps = _read_lap_keys(os.path.join(timing_dir(cfg, ref), "laps.json"))
        with open(os.path.join(timing_dir(cfg, ref), "_SUCCESS")) as f:
            remote = json.load(f).get("remote_session_name")
        out = telemetry_dir(cfg, ref)
        try:
            st = source.fetch_telemetry(ref, laps, out, workers, remote_session_name=remote)
        except Exception as exc:
            if source.name == "tracinginsights":
                log.error("telemetry failed for %s: %s", ref.rel, exc)
                continue
            log.warning("FastF1 telemetry failed for %s (%s); using TracingInsights", ref.rel, exc)
            st = TracingInsightsSource(cfg).fetch_telemetry(ref, laps, out, workers, remote_session_name=remote)
        _mark_success(out, {"source": source.name, **st})
        totals["sessions"] += 1
        totals["downloaded"] += st.get("downloaded", 0)
        totals["missing"] += st.get("missing", 0)
        log.info("telemetry %s %s: %s", ref.event_name, ref.rel, st)
    return totals
