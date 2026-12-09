"""Data access for the web app.

Reads the pipeline's Delta tables directly:
* locally / any filesystem: delta-rs (``deltalake``), no Spark needed;
* on Databricks Apps: a SQL warehouse (set DATABRICKS_WAREHOUSE_ID; tables in F1LAB_CATALOG).
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))  # make f1lab importable without installing

LAKE_ROOT = os.environ.get("F1LAB_LAKE_ROOT", str(ROOT / "data" / "lake"))
WAREHOUSE = os.environ.get("DATABRICKS_WAREHOUSE_ID")
CATALOG = os.environ.get("F1LAB_CATALOG", "f1lab")

COMPOUND_COLORS = {"SOFT": "#d6262b", "MEDIUM": "#e8b100", "HARD": "#9a9a9a", "INTERMEDIATE": "#2e9e44", "WET": "#1f6fc4"}


@st.cache_resource(show_spinner=False)
def _connection():  # pragma: no cover - only on Databricks
    """One warehouse connection per app process: opening a new one for every query costs seconds."""
    from databricks import sql
    from databricks.sdk.core import Config

    cfg = Config()
    return sql.connect(server_hostname=cfg.host, http_path=f"/sql/1.0/warehouses/{WAREHOUSE}",
                       credentials_provider=lambda: cfg.authenticate)


def _sql(query: str) -> pd.DataFrame:  # pragma: no cover - only on Databricks
    for attempt in (1, 2):
        try:
            with _connection().cursor() as cur:
                cur.execute(query)
                return cur.fetchall_arrow().to_pandas()
        except Exception:
            if attempt == 2:
                raise
            _connection.clear()  # expired session or restarted warehouse: reconnect once


def _lit(v) -> str:
    if isinstance(v, str):
        return "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
    if isinstance(v, (bool, np.bool_)):
        return "TRUE" if v else "FALSE"
    return str(v)


def _where(filters: tuple) -> str:
    parts = []
    for c, op, v in filters:
        if op == "in":
            v = tuple(v)
            parts.append(f"{c} IN ({', '.join(_lit(x) for x in v)})" if v else "1 = 0")
        else:
            parts.append(f"{c} {'=' if op == '==' else op} {_lit(v)}")
    return (" WHERE " + " AND ".join(parts)) if parts else ""


def _local(layer: str, name: str, filters: tuple, columns: tuple | None) -> pd.DataFrame:
    from deltalake import DeltaTable

    path = f"{LAKE_ROOT}/{layer}/{name}"
    if not os.path.isdir(os.path.join(path, "_delta_log")):
        return pd.DataFrame()
    ds = DeltaTable(path).to_pyarrow_dataset()
    expr = None
    for c, op, v in filters:
        f = pc.field(c)
        e = {"==": f == v, "!=": f != v, "<": f < v, "<=": f <= v, ">": f > v, ">=": f >= v}.get(op) if op != "in" else f.isin(list(v))
        expr = e if expr is None else expr & e
    return ds.to_table(filter=expr, columns=list(columns) if columns else None).to_pandas()


@st.cache_data(show_spinner=False, ttl=600)
def table(layer: str, name: str, filters: tuple = (), columns: tuple | None = None, distinct: bool = False) -> pd.DataFrame:
    """filters: tuple of (column, op, value) with op in ==, !=, <, <=, >, >=, in.

    On the full 2018-2026 data the big tables (silver.telemetry, gold.lap_features, gold.telemetry_lap_index) are far
    too large to load whole: always filter them on the partition columns (season, round) and list the ``columns``.
    """
    if WAREHOUSE:
        cols = ", ".join(columns) if columns else "*"
        return _sql(f"SELECT {'DISTINCT ' if distinct else ''}{cols} FROM {CATALOG}.{layer}.{name}{_where(filters)}")
    df = _local(layer, name, filters, columns)
    return df.drop_duplicates().reset_index(drop=True) if distinct else df


@st.cache_data(show_spinner=False, ttl=600)
def count_by(layer: str, name: str, by: tuple, filters: tuple = ()) -> pd.DataFrame:
    """Row counts per group of ``by`` (column ``n``). Aggregated in the warehouse, so only the counts travel."""
    if WAREHOUSE:
        cols = ", ".join(by)
        return _sql(f"SELECT {cols}, COUNT(*) AS n FROM {CATALOG}.{layer}.{name}{_where(filters)} GROUP BY {cols}")
    df = _local(layer, name, filters, tuple(by))
    if df.empty:
        return pd.DataFrame(columns=[*by, "n"])
    return df.groupby(list(by), dropna=False).size().rename("n").reset_index()


@st.cache_data(show_spinner=False, ttl=600)
def _warehouse_tables(layer: str) -> frozenset:  # pragma: no cover - only on Databricks
    try:
        df = _sql(f"SHOW TABLES IN {CATALOG}.{layer}")
    except Exception:
        return frozenset()
    col = "tableName" if "tableName" in df.columns else df.columns[1]
    return frozenset(df[col].str.lower())


def exists(layer: str, name: str) -> bool:
    """Whether a table exists (optional tables such as gold.track_corners are skipped when missing)."""
    if WAREHOUSE:
        return name.lower() in _warehouse_tables(layer)
    return os.path.isdir(f"{LAKE_ROOT}/{layer}/{name}/_delta_log")


@st.cache_data(show_spinner=False, ttl=600)
def events() -> pd.DataFrame:
    ev = table("gold", "events")
    if ev.empty:
        return ev
    ev = ev.sort_values(["season", "round"])
    ev["label"] = ev["round"].astype(int).astype(str).str.zfill(2) + " · " + ev["event_name"]
    return ev


def pick_event(key: str, df: pd.DataFrame | None = None, default_latest: bool = True, label: str = "Event"):
    """Season + event selectors. ``df`` (season, round) restricts choices to events with data."""
    ev = events()
    if df is not None and len(df):
        ev = ev.merge(df[["season", "round"]].drop_duplicates(), on=["season", "round"])
    if ev.empty:
        st.warning("No data yet: run the pipeline first (`python -m f1lab run --profile local`).")
        st.stop()
    seasons = sorted(ev["season"].unique(), reverse=True)
    c1, c2 = st.columns([1, 3])
    season = c1.selectbox("Season", seasons, key=f"{key}_season")
    sub = ev[ev["season"] == season]
    labels = list(sub["label"])
    label_sel = c2.selectbox(label, labels, index=len(labels) - 1 if default_latest else 0, key=f"{key}_event")
    row = sub[sub["label"] == label_sel].iloc[0]
    return int(season), int(row["round"]), row


def team_colors(season: int, rnd: int) -> dict[str, str]:
    d = table("bronze", "drivers", (("season", "==", season), ("round", "==", rnd)), ("driver", "team_color"))
    if d.empty:
        return {}
    d = d.dropna().drop_duplicates("driver")
    return {r.driver: f"#{r.team_color}" if not str(r.team_color).startswith("#") else r.team_color for r in d.itertuples()}


def fmt_time(s: float | None) -> str:
    if s is None or pd.isna(s):
        return "–"
    m, sec = divmod(float(s), 60)
    if m >= 60:
        h, m = divmod(m, 60)
        return f"{int(h)}:{int(m):02d}:{sec:06.3f}"
    return f"{int(m)}:{sec:06.3f}" if m else f"{sec:.3f}"
