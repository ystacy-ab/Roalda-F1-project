"""Data quality checks across layers, including cross-source reconciliation.

Results are appended to ops.dq_results (one row per check per run). Checks with severity
"error" fail the task (and therefore the workflow) when ``quality.fail_on_error`` is true.
"""
from __future__ import annotations

import datetime as dt
import logging
from dataclasses import dataclass

from pyspark.sql import functions as F

from .config import Config
from .storage import Lake

log = logging.getLogger(__name__)


@dataclass
class Check:
    table: str
    name: str
    severity: str        # error | warn
    value: float
    threshold: float
    op: str              # >= | <= | ==
    detail: str = ""

    @property
    def passed(self) -> bool:
        if self.value is None:
            return False
        return {"<=": self.value <= self.threshold, ">=": self.value >= self.threshold,
                "==": self.value == self.threshold}[self.op]


def _ratio(num, den) -> float:
    return float(num) / float(den) if den else 0.0


def run_checks(cfg: Config, lake: Lake) -> list[Check]:
    checks: list[Check] = []
    laps_b = lake.read("bronze", "laps")
    n_b = laps_b.count()
    checks.append(Check("bronze.laps", "row_count", "error", n_b, 1, ">="))
    dups = n_b - laps_b.dropDuplicates(["season", "round", "session", "driver", "lap_number"]).count()
    checks.append(Check("bronze.laps", "duplicate_key_share", "error", _ratio(dups, n_b), 0.001, "<="))

    laps = lake.read("silver", "laps")
    race = laps.where(F.col("session") == "R")
    agg = race.agg(F.count("*").alias("n"), F.sum(F.col("is_clean").cast("int")).alias("clean"),
                   F.sum(F.col("compound").isNotNull().cast("int")).alias("with_compound"),
                   F.sum((F.col("is_clean") & ~F.col("lap_time_s").between(55, 200)).cast("int")).alias("bad_clean_time"),
                   F.sum((F.col("fuel_corrected_lap_time_s") > F.col("lap_time_s")).cast("int")).alias("bad_fuel")).collect()[0]
    checks += [
        Check("silver.laps", "race_clean_lap_share", "warn", _ratio(agg["clean"], agg["n"]), 0.6, ">=",
              "share of race laps usable for modelling"),
        Check("silver.laps", "race_compound_completeness", "error", _ratio(agg["with_compound"], agg["n"]), 0.95, ">="),
        Check("silver.laps", "clean_lap_time_out_of_range", "error", float(agg["bad_clean_time"]), 0, "<="),
        Check("silver.laps", "fuel_correction_increases_time", "error", float(agg["bad_fuel"]), 0, "<="),
    ]
    sessions = lake.read("bronze", "sessions").where(F.col("session") == "R").count()
    races_with_laps = race.select("season", "round").distinct().count()
    checks.append(Check("silver.laps", "races_with_laps_share", "error", _ratio(races_with_laps, sessions), 0.98, ">="))

    n_silver = laps.count()
    n_gold = lake.read("gold", "lap_features").count()
    checks.append(Check("gold.lap_features", "row_count_matches_silver", "error", float(n_gold - n_silver), 0, "=="))
    st = lake.read("gold", "stints").agg(F.count("*").alias("n"), F.sum(F.col("compound").isNull().cast("int")).alias("nc")).collect()[0]
    checks.append(Check("gold.stints", "stint_compound_null_share", "warn", _ratio(st["nc"], st["n"]), 0.02, "<="))

    if lake.exists("silver", "telemetry"):
        t = lake.read("silver", "telemetry")
        per_lap = t.groupBy("season", "round", "session", "driver", "lap_number").agg(F.first("coverage_ok").alias("ok"))
        a = per_lap.agg(F.count("*").alias("n"), F.sum(F.col("ok").cast("int")).alias("ok")).collect()[0]
        checks.append(Check("silver.telemetry", "lap_coverage_ok_share", "warn", _ratio(a["ok"], a["n"]), 0.85, ">="))
        b = t.agg(F.count("*").alias("n"), F.sum(F.col("x").isNull().cast("int")).alias("nx"),
                  F.sum((~F.col("speed").between(0, 400)).cast("int")).alias("bad_speed")).collect()[0]
        checks.append(Check("silver.telemetry", "gps_null_share", "warn", _ratio(b["nx"], b["n"]), 0.02, "<="))
        checks.append(Check("silver.telemetry", "speed_out_of_range", "error", float(b["bad_speed"] or 0), 0, "<="))

    # ---- cross-source reconciliation ------------------------------------------------
    if lake.exists("silver", "results"):
        res = lake.read("silver", "results").select("season", "round", "driver", F.col("laps").alias("jolpica_laps"))
        ours = race.groupBy("season", "round", "driver").agg(F.max("lap_number").alias("our_laps"))
        j = ours.join(res, ["season", "round", "driver"])
        m = j.agg(F.count("*").alias("n"), F.sum((F.abs(F.col("our_laps") - F.col("jolpica_laps")) <= 1).cast("int")).alias("ok")).collect()[0]
        checks.append(Check("cross.timing_vs_jolpica", "laps_completed_agreement", "warn", _ratio(m["ok"], m["n"]), 0.95, ">=",
                            f"{m['n']} driver-races compared"))
    if lake.exists("bronze", "jolpica_pitstops") and lake.exists("silver", "results"):
        codes = lake.read("silver", "results").select("season", "round", "driver_id", "driver")
        jp = (lake.read("bronze", "jolpica_pitstops").join(codes, ["season", "round", "driver_id"])
              .groupBy("season", "round", "driver").agg(F.count("*").alias("j_stops")))
        op = (lake.read("silver", "pit_events").where("session = 'R'").groupBy("season", "round", "driver")
              .agg(F.count("*").alias("our_stops")))
        j = jp.join(op, ["season", "round", "driver"], "left").fillna(0, ["our_stops"])
        m = j.agg(F.count("*").alias("n"), F.sum((F.col("j_stops") == F.col("our_stops")).cast("int")).alias("ok")).collect()[0]
        checks.append(Check("cross.pit_stops_vs_jolpica", "pit_count_agreement", "warn", _ratio(m["ok"], m["n"]), 0.85, ">=",
                            f"{m['n']} driver-races compared"))
    if lake.exists("bronze", "openf1_stints") and lake.exists("bronze", "openf1_sessions"):
        sess = lake.read("bronze", "openf1_sessions").where("session_name = 'Race'").select(F.col("session_key").cast("long").alias("sk"))
        o = (lake.read("bronze", "openf1_stints").withColumn("sk", F.col("session_key").cast("long")).join(sess, "sk")
             .select(F.col("season").cast("int").alias("season"), F.col("round").cast("int").alias("round"),
                     F.col("driver_number").cast("string").alias("driver_number"), F.col("stint_number").cast("int").alias("stint"),
                     F.col("compound").alias("o_compound")))
        ours = (lake.read("gold", "stints").where("session = 'R'")
                .join(laps.select("season", "round", "driver", "driver_number").distinct(), ["season", "round", "driver"])
                .select("season", "round", "driver_number", "stint", "compound"))
        j = ours.join(o, ["season", "round", "driver_number", "stint"])
        m = j.agg(F.count("*").alias("n"), F.sum((F.col("compound") == F.col("o_compound")).cast("int")).alias("ok")).collect()[0]
        if m["n"]:
            checks.append(Check("cross.stints_vs_openf1", "compound_agreement", "warn", _ratio(m["ok"], m["n"]), 0.9, ">=",
                                f"{m['n']} stints compared"))
    return checks


def run_quality_checks(cfg: Config, lake: Lake, full: bool = False) -> dict:
    checks = run_checks(cfg, lake)
    run_ts = dt.datetime.now(dt.timezone.utc)
    rows = [(run_ts, c.table, c.name, c.severity, float(c.value) if c.value is not None else None, float(c.threshold), c.op,
             c.passed, c.detail) for c in checks]
    df = lake.spark.createDataFrame(rows, "run_ts timestamp, table_name string, check_name string, severity string, "
                                          "value double, threshold double, op string, passed boolean, detail string")
    lake.append(df, "ops", "dq_results")
    for c in checks:
        (log.info if c.passed else log.warning)("DQ %-4s %-5s %s.%s = %.4f (%s %s) %s", "OK" if c.passed else "FAIL",
                                                 c.severity, c.table, c.name, c.value or 0, c.op, c.threshold, c.detail)
    failed = [c for c in checks if not c.passed and c.severity == "error"]
    if failed and cfg.get("quality.fail_on_error", True):
        raise RuntimeError(f"{len(failed)} data quality checks failed: {[c.table + '.' + c.name for c in failed]}")
    return {"checks": len(checks), "failed_errors": len(failed), "failed_warnings": sum(1 for c in checks if not c.passed and c.severity == "warn")}
