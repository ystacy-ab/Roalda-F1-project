"""OpenF1 ingestion (2023+): stints, pit stops (incl. stationary time), weather, race control.

Output: {landing}/openf1/season=YYYY/meetings.json, sessions.json
        {landing}/openf1/season=YYYY/meeting=KEY/{endpoint}.json  (+ _SUCCESS)
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os

from ..config import Config
from ..http import NotFound, RateLimitedClient

log = logging.getLogger(__name__)


def _save(path: str, obj) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f)
    os.replace(path + ".tmp", path)


def ingest_openf1(cfg: Config, force: bool = False) -> dict:
    if not cfg.get("openf1.enabled", True):
        return {}
    client = RateLimitedClient(float(cfg.get("openf1.min_interval_s", 2.1)))
    base = cfg.get("openf1.base_url")
    endpoints = cfg.get("openf1.endpoints")
    now = dt.datetime.now(dt.timezone.utc)
    stats = {"meetings": 0, "failed": 0}
    for season in [s for s in cfg.seasons if s >= int(cfg.get("openf1.min_season", 2023))]:
        root = os.path.join(cfg.landing_root, "openf1", f"season={season}")
        meetings = client.get_json(f"{base}/meetings", {"year": season})
        sessions = client.get_json(f"{base}/sessions", {"year": season})
        _save(os.path.join(root, "meetings.json"), meetings)
        _save(os.path.join(root, "sessions.json"), sessions)
        for m in meetings:
            name = m.get("meeting_name", "")
            if "Testing" in name or (cfg.events and name not in cfg.events):
                continue
            ends = [dt.datetime.fromisoformat(s["date_end"]) for s in sessions
                    if s["meeting_key"] == m["meeting_key"] and s.get("date_end")]
            if not ends or max(ends) + dt.timedelta(hours=12) > now:
                continue  # weekend not finished yet
            mdir = os.path.join(root, f"meeting={m['meeting_key']}")
            if os.path.exists(os.path.join(mdir, "_SUCCESS")) and not force:
                continue
            try:
                for ep in endpoints:
                    try:
                        data = client.get_json(f"{base}/{ep}", {"meeting_key": m["meeting_key"]})
                    except NotFound:
                        data = []
                    if isinstance(data, dict):  # error payloads come back as objects
                        log.warning("openf1 %s %s: %s", ep, m["meeting_key"], str(data)[:200])
                        data = []
                    _save(os.path.join(mdir, f"{ep}.json"), data)
                _save(os.path.join(mdir, "_SUCCESS"), {"meeting_name": name, "ingested_at": now.isoformat()})
                stats["meetings"] += 1
            except Exception as exc:
                stats["failed"] += 1
                log.error("openf1 meeting %s failed: %s", m["meeting_key"], exc)
        log.info("openf1 %s done", season)
    return stats
