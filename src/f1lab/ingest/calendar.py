"""Season calendar (events + sessions) from FastF1's schedule backend, Jolpica as fallback.

Output: {landing}/calendar/season=YYYY/schedule.json  (list of events with sessions)
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os

import pandas as pd

from ..config import SESSION_NAME_TO_CODE, Config
from ..http import RateLimitedClient

log = logging.getLogger(__name__)


def _session_code(name: str) -> str | None:
    return SESSION_NAME_TO_CODE.get(name)


def _ts(v) -> str | None:
    if v is None or pd.isna(v):
        return None
    t = pd.Timestamp(v)
    if t.tzinfo is None:
        t = t.tz_localize("UTC")
    return t.tz_convert("UTC").isoformat()


def schedule_from_fastf1(season: int) -> list[dict]:
    import fastf1

    fastf1.set_log_level("ERROR")
    sch = fastf1.get_event_schedule(season, include_testing=False)
    events = []
    for _, row in sch.iterrows():
        sessions = []
        for i in range(1, 6):
            name = row.get(f"Session{i}")
            if not isinstance(name, str) or not name or name == "None":
                continue
            code = _session_code(name)
            if code is None:
                continue
            sessions.append({"code": code, "name": name, "date_utc": _ts(row.get(f"Session{i}DateUtc"))})
        events.append({
            "season": season,
            "round": int(row["RoundNumber"]),
            "event_name": row["EventName"],
            "official_name": row.get("OfficialEventName"),
            "country": row.get("Country"),
            "location": row.get("Location"),
            "event_format": row.get("EventFormat"),
            "event_date": _ts(row.get("EventDate")),
            "sessions": sessions,
        })
    return events


def schedule_from_jolpica(season: int, cfg: Config) -> list[dict]:
    client = RateLimitedClient(cfg.get("jolpica.min_interval_s", 0.3))
    data = client.get_json(f"{cfg.get('jolpica.base_url')}/{season}/races.json", {"limit": 100})
    events = []
    for race in data["MRData"]["RaceTable"]["Races"]:
        def _d(block):
            if not block:
                return None
            return f"{block['date']}T{block.get('time', '00:00:00Z').rstrip('Z')}+00:00"
        sessions = [{"code": "R", "name": "Race", "date_utc": _d(race)}]
        for key, code, name in [("Qualifying", "Q", "Qualifying"), ("Sprint", "S", "Sprint"),
                                ("SprintQualifying", "SQ", "Sprint Qualifying"), ("FirstPractice", "FP1", "Practice 1"),
                                ("SecondPractice", "FP2", "Practice 2"), ("ThirdPractice", "FP3", "Practice 3")]:
            if race.get(key):
                sessions.append({"code": code, "name": name, "date_utc": _d(race[key])})
        events.append({"season": season, "round": int(race["round"]), "event_name": race["raceName"],
                       "official_name": race["raceName"], "country": race["Circuit"]["Location"]["country"],
                       "location": race["Circuit"]["Location"]["locality"], "event_format": None,
                       "event_date": _d(race), "sessions": sessions})
    return events


def calendar_path(cfg: Config, season: int) -> str:
    return os.path.join(cfg.landing_root, "calendar", f"season={season}", "schedule.json")


def ingest_calendar(cfg: Config, force: bool = False) -> None:
    current = dt.datetime.now(dt.timezone.utc).year
    for season in cfg.seasons:
        path = calendar_path(cfg, season)
        if os.path.exists(path) and season < current and not force:
            continue  # past seasons never change
        try:
            events = schedule_from_fastf1(season)
            source = "fastf1"
        except Exception as exc:  # pragma: no cover - network dependent
            log.warning("FastF1 schedule failed for %s (%s); falling back to Jolpica", season, exc)
            events = schedule_from_jolpica(season, cfg)
            source = "jolpica"
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            json.dump({"season": season, "source": source, "events": events}, f, indent=1, default=str)
        log.info("calendar %s: %d events (%s)", season, len(events), source)


def load_calendar(cfg: Config) -> list[dict]:
    events = []
    for season in cfg.seasons:
        path = calendar_path(cfg, season)
        if os.path.exists(path):
            with open(path) as f:
                events.extend(json.load(f)["events"])
    return events
