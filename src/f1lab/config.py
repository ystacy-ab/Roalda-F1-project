"""Pipeline configuration: YAML profiles with inheritance and environment overrides."""
from __future__ import annotations

import copy
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONF_DIR = PROJECT_ROOT / "conf"

# Session naming. FastF1 / TracingInsights folder name -> short code used everywhere in the lake.
SESSION_NAME_TO_CODE = {
    "Practice 1": "FP1",
    "Practice 2": "FP2",
    "Practice 3": "FP3",
    "Qualifying": "Q",
    "Sprint Qualifying": "SQ",
    "Sprint Shootout": "SQ",
    "Sprint": "S",
    "Race": "R",
}
RACE_SESSIONS = ("R", "S")
DRY_COMPOUND_ORDER = ["HYPERSOFT", "ULTRASOFT", "SUPERSOFT", "SOFT", "MEDIUM", "HARD", "SUPERHARD"]
WET_COMPOUNDS = ("INTERMEDIATE", "WET")


def _deep_merge(base: dict, override: dict) -> dict:
    out = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def _load_yaml(path: Path) -> dict:
    with open(path) as f:
        data = yaml.safe_load(f) or {}
    parent = data.pop("extends", None)
    if parent:
        data = _deep_merge(_load_yaml(path.parent / parent), data)
    return data


@dataclass
class Config:
    raw: dict[str, Any]
    profile_path: Path
    overrides: dict[str, Any] = field(default_factory=dict)

    def __getitem__(self, key: str) -> Any:
        return self.raw[key]

    def get(self, dotted: str, default: Any = None) -> Any:
        cur: Any = self.raw
        for part in dotted.split("."):
            if not isinstance(cur, dict) or part not in cur:
                return default
            cur = cur[part]
        return cur

    # ---- paths -----------------------------------------------------------
    def _resolve(self, p: str) -> str:
        # "{catalog}" lets volume paths follow the catalog (e.g. /Volumes/{catalog}/raw/files)
        p = p.replace("{catalog}", self.catalog)
        if "://" in p or p.startswith("/Volumes") or p.startswith("dbfs:"):
            return p
        path = Path(p)
        if not path.is_absolute():
            path = (PROJECT_ROOT / path).resolve()
        return str(path)

    @property
    def landing_root(self) -> str:
        return self._resolve(os.environ.get("F1LAB_LANDING_ROOT", self.get("storage.landing_root")))

    @property
    def lake_root(self) -> str:
        return self._resolve(os.environ.get("F1LAB_LAKE_ROOT", self.get("storage.lake_root")))

    @property
    def storage_mode(self) -> str:
        return os.environ.get("F1LAB_STORAGE_MODE", self.get("storage.mode", "path"))

    @property
    def catalog(self) -> str:
        return os.environ.get("F1LAB_CATALOG") or self.get("storage.catalog", "f1lab")

    # ---- scope -------------------------------------------------------------
    @property
    def seasons(self) -> list[int]:
        return [int(s) for s in self.overrides.get("seasons") or self.get("scope.seasons")]

    @property
    def events(self) -> list[str]:
        return list(self.overrides.get("events") or self.get("scope.events") or [])

    @property
    def sessions(self) -> list[str]:
        return list(self.get("scope.sessions"))

    def start_fuel_kg(self, season: int) -> float:
        table = {int(k): float(v) for k, v in self.get("domain.start_fuel_kg").items()}
        return table.get(int(season), table[max(table)])

    def era_of(self, season: int) -> str:
        for name, (lo, hi) in self.get("domain.regulation_eras").items():
            if lo <= int(season) <= hi:
                return name
        return "unknown"


def load_config(profile: str | None = None, **overrides: Any) -> Config:
    """Load a profile (name in conf/ or a path). Defaults to $F1LAB_PROFILE or 'pipeline'."""
    profile = profile or os.environ.get("F1LAB_PROFILE", "pipeline")
    path = Path(profile)
    if not path.suffix:
        path = CONF_DIR / f"{profile}.yml"
    if not path.is_absolute() and not path.exists():
        path = CONF_DIR / path.name
    raw = _load_yaml(path)
    return Config(raw=raw, profile_path=path, overrides={k: v for k, v in overrides.items() if v})
