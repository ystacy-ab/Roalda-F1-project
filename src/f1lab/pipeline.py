"""Task registry, DAG runner and CLI.

The same task functions are used by the local runner (``python -m f1lab run``) and by the
Databricks Workflows job (each job task calls ``python -m f1lab task <name>``).
"""
from __future__ import annotations

import argparse
import importlib
import logging
import os
import sys
import time
from dataclasses import dataclass, field
from graphlib import TopologicalSorter

from .config import Config, load_config

log = logging.getLogger("f1lab")


@dataclass
class Task:
    name: str
    target: str            # "module:function"
    deps: list[str] = field(default_factory=list)
    spark: bool = True
    description: str = ""


TASKS: list[Task] = [
    Task("calendar", "f1lab.ingest.calendar:ingest_calendar", [], False, "season calendars (FastF1 schedule / Jolpica)"),
    Task("ingest_timing", "f1lab.ingest.timing:ingest_timing", ["calendar"], False, "laps, weather, race control -> landing"),
    Task("ingest_telemetry", "f1lab.ingest.timing:ingest_telemetry", ["ingest_timing"], False, "per-lap car telemetry -> landing"),
    Task("ingest_jolpica", "f1lab.ingest.jolpica:ingest_jolpica", ["calendar"], False, "results, pit stops, circuits -> landing"),
    Task("ingest_openf1", "f1lab.ingest.openf1:ingest_openf1", ["calendar"], False, "stints, pit, weather (2023+) -> landing"),
    Task("bronze", "f1lab.bronze:build_bronze", ["ingest_timing", "ingest_telemetry", "ingest_jolpica", "ingest_openf1"], True, "landing -> bronze Delta"),
    Task("silver_laps", "f1lab.silver.laps:build_silver", ["bronze"], True, "clean laps, weather, race control, results"),
    Task("silver_telemetry", "f1lab.silver.telemetry:build_silver_telemetry", ["bronze"], True, "telemetry aligned to distance grid"),
    Task("gold", "f1lab.gold:build_gold", ["silver_laps", "silver_telemetry"], True, "curated aggregates + model features"),
    Task("quality", "f1lab.quality:run_quality_checks", ["gold"], True, "data quality checks"),
    Task("tyre_model", "f1lab.models.tyre_deg:train_tyre_models", ["gold"], True, "tyre degradation curves"),
    Task("laptime_model", "f1lab.models.laptime:train_laptime_model", ["gold"], True, "Spark ML lap-time model"),
    Task("strategy", "f1lab.strategy.batch:run_strategy", ["tyre_model"], True, "Monte Carlo strategy + race review"),
    Task("regulation_2026", "f1lab.analysis.regulation_2026:run_regulation_analysis", ["gold", "tyre_model"], True, "2026 natural experiment"),
    Task("report", "f1lab.analysis.eda:build_report", ["quality", "laptime_model", "strategy", "regulation_2026"], True, "EDA figures + markdown report"),
]
TASK_BY_NAME = {t.name: t for t in TASKS}


def _resolve(target: str):
    mod, fn = target.split(":")
    return getattr(importlib.import_module(mod), fn)


def run_task(name: str, cfg: Config, full: bool = False, force: bool = False):
    task = TASK_BY_NAME[name]
    fn = _resolve(task.target)
    t0 = time.time()
    log.info("▶ %s — %s", name, task.description)
    kwargs = {}
    if task.spark:
        from .spark import get_spark
        from .storage import Lake

        kwargs["lake"] = Lake(cfg, get_spark())
        kwargs["full"] = full
    else:
        kwargs["force"] = force
    result = fn(cfg, **kwargs)
    log.info("✔ %s finished in %.1fs %s", name, time.time() - t0, result if isinstance(result, dict) else "")
    return result


def plan(selected: list[str] | None, start_from: str | None) -> list[str]:
    order = list(TopologicalSorter({t.name: set(t.deps) for t in TASKS}).static_order())
    if start_from:
        downstream = {start_from}
        for name in order:
            if set(TASK_BY_NAME[name].deps) & downstream:
                downstream.add(name)
        order = [n for n in order if n in downstream]
    if selected:
        order = [n for n in order if n in selected]
    return order


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="f1lab", description="F1 Strategy Lab pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)
    for cmd in ("run", "task"):
        sp = sub.add_parser(cmd)
        if cmd == "task":
            sp.add_argument("name", choices=list(TASK_BY_NAME))
        else:
            sp.add_argument("--tasks", help="comma separated subset of tasks")
            sp.add_argument("--from", dest="start_from", choices=list(TASK_BY_NAME), help="run this task and everything downstream")
        sp.add_argument("--profile", default=None, help="config profile in conf/ (default: $F1LAB_PROFILE or pipeline)")
        sp.add_argument("--catalog", help="Unity Catalog catalog for the databricks profile (default: f1lab)")
        sp.add_argument("--seasons", help="override seasons, e.g. 2024,2025")
        sp.add_argument("--events", help="override events, e.g. 'Italian Grand Prix'")
        sp.add_argument("--full", action="store_true", help="recompute all partitions, not only new rounds")
        sp.add_argument("--force", action="store_true", help="re-download data that already exists")
    sub.add_parser("list")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    if args.cmd == "list":
        for name in plan(None, None):
            t = TASK_BY_NAME[name]
            print(f"{name:18s} <- {', '.join(t.deps) or '-':55s} {t.description}")
        return 0

    if args.catalog:
        os.environ["F1LAB_CATALOG"] = args.catalog
    seasons = [int(s) for s in args.seasons.split(",")] if args.seasons else None
    events = [e.strip() for e in args.events.split(",")] if args.events else None
    cfg = load_config(args.profile, seasons=seasons, events=events)
    names = [args.name] if args.cmd == "task" else plan(args.tasks.split(",") if args.tasks else None, args.start_from)
    log.info("profile=%s tasks=%s", cfg.profile_path.name, names)
    t0 = time.time()
    for name in names:
        run_task(name, cfg, full=args.full, force=args.force)
    log.info("pipeline finished in %.1f min", (time.time() - t0) / 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
