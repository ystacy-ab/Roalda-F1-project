"""Jolpica-F1 (Ergast successor) ingestion: results, qualifying, sprint, pit stops, circuits, drivers.

Output: {landing}/jolpica/season=YYYY/{resource}.json and .../pitstops/round=RR.json
Raw API payloads are stored unchanged (paged resources are stored as a list of pages).
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import os

from ..config import Config
from ..http import NotFound, RateLimitedClient
from .calendar import load_calendar

log = logging.getLogger(__name__)

SEASON_RESOURCES = ["races", "results", "qualifying", "sprint", "circuits", "drivers", "constructors"]


def _paged(client: RateLimitedClient, url: str, page: int) -> list[dict]:
    pages, offset = [], 0
    while True:
        data = client.get_json(url, {"limit": page, "offset": offset})
        pages.append(data)
        mr = data["MRData"]
        total = int(mr["total"])
        offset += int(mr["limit"])
        if offset >= total:
            return pages


def _save(path: str, obj) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f)
    os.replace(path + ".tmp", path)


def ingest_jolpica(cfg: Config, force: bool = False) -> dict:
    if not cfg.get("jolpica.enabled", True):
        return {}
    client = RateLimitedClient(float(cfg.get("jolpica.min_interval_s", 0.3)))
    base = cfg.get("jolpica.base_url")
    page = int(cfg.get("jolpica.page_size", 100))
    now = dt.datetime.now(dt.timezone.utc)
    calendar = load_calendar(cfg)
    n_req = 0
    for season in cfg.seasons:
        root = os.path.join(cfg.landing_root, "jolpica", f"season={season}")
        season_done = season < now.year
        for res in SEASON_RESOURCES:
            path = os.path.join(root, f"{res}.json")
            if os.path.exists(path) and season_done and not force:
                continue
            try:
                pages = _paged(client, f"{base}/{season}/{res}.json", page)
            except NotFound:
                continue
            n_req += len(pages)
            _save(path, {"season": season, "resource": res, "pages": pages})
        # pit stops are only available per round
        for ev in calendar:
            if ev["season"] != season or (cfg.events and ev["event_name"] not in cfg.events):
                continue
            race = next((s for s in ev["sessions"] if s["code"] == "R"), None)
            if race is None or (race["date_utc"] and dt.datetime.fromisoformat(race["date_utc"]) + dt.timedelta(hours=12) > now):
                continue
            path = os.path.join(root, "pitstops", f"round={ev['round']:02d}.json")
            if os.path.exists(path) and not force:
                continue
            try:
                pages = _paged(client, f"{base}/{season}/{ev['round']}/pitstops.json", page)
            except NotFound:
                continue
            n_req += len(pages)
            _save(path, {"season": season, "round": ev["round"], "resource": "pitstops", "pages": pages})
        log.info("jolpica %s done", season)
    log.info("jolpica: %d requests", n_req)
    return {"requests": n_req}
