"""Exploratory analysis + run report: figures in reports/figures and reports/REPORT.md.

Generated at the end of every pipeline run from the gold / ml / analysis tables, so the report
always describes the data that the web application is showing.
"""
from __future__ import annotations

import datetime as dt
import logging
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from ..config import PROJECT_ROOT, Config  # noqa: E402
from ..storage import Lake  # noqa: E402

log = logging.getLogger(__name__)

COMPOUND_COLORS = {"SOFT": "#d6262b", "MEDIUM": "#e8b100", "HARD": "#6b6b6b", "INTERMEDIATE": "#2e9e44", "WET": "#1f6fc4"}
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
                     "grid.alpha": 0.25, "font.size": 9})


def _md_table(df: pd.DataFrame, floatfmt: str = "{:.3f}") -> str:
    if df is None or df.empty:
        return "_no data_\n"
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for _, r in df.iterrows():
        vals = [floatfmt.format(v) if isinstance(v, (float, np.floating)) and np.isfinite(v) else str(v) for v in r]
        lines.append("| " + " | ".join(vals) + " |")
    return "\n".join(lines) + "\n"


def build_report(cfg: Config, lake: Lake, full: bool = False) -> dict:
    out_dir = os.path.join(PROJECT_ROOT, "reports")
    fig_dir = os.path.join(out_dir, "figures")
    os.makedirs(fig_dir, exist_ok=True)
    md = [f"# F1 Strategy Lab: pipeline report\n\n_generated {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC, "
          f"profile `{cfg.profile_path.name}`_\n"]

    # ---- data volume ------------------------------------------------------------
    vols = []
    for layer, name in [("bronze", "laps"), ("bronze", "telemetry"), ("bronze", "weather"), ("bronze", "race_control"),
                        ("bronze", "jolpica_results"), ("bronze", "jolpica_pitstops"), ("bronze", "openf1_stints"),
                        ("silver", "laps"), ("silver", "telemetry"), ("silver", "pit_events"), ("gold", "lap_features"),
                        ("gold", "stints"), ("gold", "lap_segments"), ("ml", "tyre_deg_fits"),
                        ("ml", "strategy_recommendations"), ("ml", "race_review")]:
        if lake.exists(layer, name):
            vols.append({"table": f"{layer}.{name}", "rows": lake.read(layer, name).count()})
    sessions = lake.read("bronze", "sessions").groupBy("season").agg(F.count("*").alias("sessions"),
                                                                     F.countDistinct("round").alias("events")).orderBy("season").toPandas()
    md += ["## Data volume\n", _md_table(pd.DataFrame(vols), "{:,.0f}"), "\nSessions ingested per season:\n\n",
           _md_table(sessions, "{:.0f}")]

    # ---- data quality -----------------------------------------------------------
    if lake.exists("ops", "dq_results"):
        dq = lake.read("ops", "dq_results")
        last = dq.agg(F.max("run_ts")).collect()[0][0]
        dqp = dq.where(F.col("run_ts") == last).select("table_name", "check_name", "severity", "value", "threshold", "passed").toPandas()
        md += ["\n## Data quality (latest run)\n", _md_table(dqp, "{:.4f}")]

    # ---- laps: validity + pace by compound -----------------------------------------
    lf = lake.read("gold", "lap_features")
    reasons = (lake.read("silver", "laps").where("session = 'R'")
               .withColumn("reason", F.explode(F.split(F.coalesce("invalid_reason", F.lit("clean")), ",")))
               .groupBy("reason").count().orderBy(F.desc("count")).toPandas())
    md += ["\n## Lap cleaning (race laps)\n", "Laps can have several reasons; `clean` laps are used for modelling.\n\n",
           _md_table(reasons, "{:,.0f}")]

    era_comp = (lf.where("session = 'R' AND is_clean AND compound IN ('SOFT','MEDIUM','HARD')")
                .groupBy("regulation_era", "compound").agg(F.expr("percentile_approx(delta_to_driver_ref_s, 0.5)").alias("median_delta_s"),
                                                           F.avg("tyre_life").alias("avg_tyre_life"), F.count("*").alias("laps"))
                .orderBy("regulation_era", "compound").toPandas())
    md += ["\n## Pace and usage by compound and era\n", _md_table(era_comp)]

    # ---- tyre degradation curves (era level) -------------------------------------------
    curves = lake.read("ml", "tyre_deg_curves").where("level = 'era' AND NOT extrapolated").toPandas()
    if len(curves):
        eras = sorted(curves["regulation_era"].dropna().unique())
        fig, axes = plt.subplots(1, len(eras), figsize=(3.2 * len(eras), 3), sharey=True)
        axes = np.atleast_1d(axes)
        for ax, era in zip(axes, eras):
            for comp, g in curves[curves["regulation_era"] == era].groupby("compound"):
                ax.plot(g["tyre_life"], g["delta_s"], color=COMPOUND_COLORS.get(comp), label=comp, lw=2)
            ax.set_title(f"era {era}")
            ax.set_xlabel("tyre age (laps)")
        axes[0].set_ylabel("lap time vs driver median (s)")
        axes[0].legend(frameon=False)
        fig.suptitle("Tyre degradation by compound and regulation era (fuel-corrected)")
        fig.tight_layout()
        fig.savefig(os.path.join(fig_dir, "tyre_degradation_by_era.png"))
        plt.close(fig)
        md += ["\n## Tyre degradation\n", "![tyre degradation](figures/tyre_degradation_by_era.png)\n"]
        fits = lake.read("ml", "tyre_deg_fits").where("level = 'era'").select(
            "regulation_era", "compound", "a", "b", "c", "n_laps", "rmse", "deg_per_lap_s").orderBy("regulation_era", "compound").toPandas()
        md.append(_md_table(fits))

    # ---- pit loss and safety cars by circuit -------------------------------------------
    pit = lake.read("gold", "circuit_pit_loss").where("season IS NULL").orderBy("pit_loss_s").toPandas()
    sc = lake.read("gold", "circuit_sc_rates").orderBy(F.desc("p_sc_race")).toPandas()
    if len(pit) and len(sc):
        fig, axes = plt.subplots(1, 2, figsize=(11, 6))
        axes[0].barh(pit["circuit_id"], pit["pit_loss_s"], color="#4a6fa5")
        axes[0].set_title("Median green-flag pit loss (s)")
        s2 = sc.sort_values("p_sc_race")
        axes[1].barh(s2["circuit_id"], s2["p_sc_race"] * 100, color="#c8553d")
        axes[1].set_title("Probability of ≥1 safety car per race (%)")
        fig.tight_layout()
        fig.savefig(os.path.join(fig_dir, "pit_loss_and_sc.png"))
        plt.close(fig)
        md += ["\n## Pit loss and safety-car risk by circuit\n", "![pit loss](figures/pit_loss_and_sc.png)\n"]

    # ---- lap time model -------------------------------------------------------------------
    if lake.exists("ml", "laptime_metrics"):
        met = lake.read("ml", "laptime_metrics").toPandas()
        piv = met.pivot_table(index=["split", "model"], columns="metric", values="value").reset_index()
        imp = lake.read("ml", "laptime_feature_importance").orderBy(F.desc("importance")).toPandas()
        md += ["\n## Lap-time model (Spark ML GBT)\n",
               f"Time-based split, test season {int(met['test_season'].iloc[0])}; target = lap time minus the race's median "
               "fuel-corrected clean lap.\n\n", _md_table(piv), "\nFeature importance:\n\n", _md_table(imp)]
        pdp = lake.read("ml", "laptime_partial_dependence").toPandas()
        f = pdp[pdp["feature"] == "fuel_kg"].sort_values("value")
        if len(f) > 1:
            slope = np.polyfit(f["value"], f["avg_prediction"], 1)[0]
            md.append(f"\nLearned fuel effect (partial dependence slope): **{slope:.4f} s/kg** "
                      f"(assumed in fuel correction: {cfg.get('domain.fuel_effect_s_per_kg')} s/kg).\n")

    # ---- strategy ----------------------------------------------------------------------------
    if lake.exists("ml", "strategy_recommendations"):
        rec = lake.read("ml", "strategy_recommendations").where("is_recommended")
        dist = rec.groupBy("n_stops").count().orderBy("n_stops").toPandas()
        rv = lake.read("ml", "race_review").where("comparable")
        winners = (rv.where("position = 1").select("season", "event_name", "driver", "actual_strategy", "actual_pit_laps",
                                                    "recommended_strategy", "recommended_pit_laps", "expected_delta_s")
                   .orderBy(F.desc("season"), "event_name").limit(25).toPandas())
        n_stops = lambda c: F.size(F.from_json(F.col(c), "array<int>"))  # noqa: E731
        agree = rv.agg(F.avg((F.col("actual_strategy") == F.col("recommended_strategy")).cast("double")).alias("same_sequence"),
                       F.avg((n_stops("actual_pit_laps") == n_stops("recommended_pit_laps")).cast("double")).alias("same_stops"),
                       F.expr("percentile_approx(expected_delta_s, 0.5)").alias("median_delta_s")).collect()[0]
        top10 = (rv.where("position <= 10").withColumn("actual_stops", n_stops("actual_pit_laps"))
                 .groupBy("season").pivot("actual_stops", [1, 2, 3]).count().orderBy("season").toPandas())
        md += ["\n## Strategy simulator\n", "Recommended number of stops across races:\n\n", _md_table(dist, "{:.0f}"),
               f"\nAcross {rv.count()} comparable driver-races, the actual compound sequence matched the recommendation in "
               f"**{(agree['same_sequence'] or 0) * 100:.0f}%** of cases and the number of stops in "
               f"**{(agree['same_stops'] or 0) * 100:.0f}%**; median expected cost of the actual plan vs the "
               f"recommendation: **{agree['median_delta_s'] or 0:.1f} s**.\n\n"
               "Stops actually made by top-10 finishers (comparable dry races):\n\n", _md_table(top10, "{:.0f}"),
               "\nThe simulator optimises one car in clean air. It does not model traffic, undercuts or track position, "
               "which push teams towards extra stops, so it recommends fewer stops than teams make.\n\n"
               "Race winners (latest 25):\n\n", _md_table(winners, "{:.1f}")]

    # ---- 2026 regulations ----------------------------------------------------------------------
    if lake.exists("analysis", "reg_did"):
        did = lake.read("analysis", "reg_did").orderBy("treatment_year", "metric").toPandas()
        md += ["\n## Regulation changes as natural experiments (difference-in-differences)\n",
               "Change at each circuit in the treatment year minus that circuit's average year-over-year change "
               "under stable rules; 95 % bootstrap CI over circuits.\n\n", _md_table(did, "{:.2f}")]
        d26 = did[did["treatment_year"] == 2026]
        if len(d26):
            fig, ax = plt.subplots(figsize=(7, 3.5))
            y = np.arange(len(d26))
            ax.errorbar(d26["did_estimate"], y, xerr=[d26["did_estimate"] - d26["ci_low"], d26["ci_high"] - d26["did_estimate"]],
                        fmt="o", color="#333", capsize=3)
            ax.axvline(0, color="#999", lw=1)
            ax.set_yticks(y, [f"{m} ({u})" for m, u in zip(d26["metric"], d26["unit"])])
            ax.set_title("Effect of the 2026 regulations (DiD estimate, 95% CI)")
            fig.tight_layout()
            fig.savefig(os.path.join(fig_dir, "regulation_2026_did.png"))
            plt.close(fig)
            md.append("\n![2026 DiD](figures/regulation_2026_did.png)\n")
    if lake.exists("analysis", "reg_speed_profile"):
        prof = lake.read("analysis", "reg_speed_profile").toPandas()
        circuits = sorted(prof["circuit_id"].unique())
        fig, axes = plt.subplots(len(circuits), 1, figsize=(10, 2.6 * len(circuits)), squeeze=False)
        for ax, c in zip(axes[:, 0], circuits):
            for season, g in prof[prof["circuit_id"] == c].groupby("season"):
                g = g.sort_values("distance_m")
                ax.plot(g["distance_m"], g["speed"], label=str(season), lw=1.2)
            ax.set_title(f"{c}: mean speed of top-10 qualifying laps")
            ax.set_ylabel("km/h")
            ax.legend(frameon=False)
        axes[-1, 0].set_xlabel("distance (m)")
        fig.tight_layout()
        fig.savefig(os.path.join(fig_dir, "regulation_speed_profiles.png"))
        plt.close(fig)
        md.append("\n![speed profiles](figures/regulation_speed_profiles.png)\n")
        if lake.exists("analysis", "reg_segment_delta"):
            seg = (lake.read("analysis", "reg_segment_delta").groupBy("circuit_id", "segment_type")
                   .agg(F.avg("speed_delta_kph").alias("avg_speed_delta_kph"), F.sum("time_delta_s").alias("time_delta_s"),
                        F.count("*").alias("segments")).orderBy("circuit_id", "segment_type").toPandas())
            md += ["\nWhere the lap time changed (2026 vs 2025, top-10 qualifying laps, by segment type):\n\n", _md_table(seg, "{:.2f}")]

    with open(os.path.join(out_dir, "REPORT.md"), "w") as f:
        f.write("\n".join(md))
    log.info("report written to %s", os.path.join(out_dir, "REPORT.md"))
    return {"report": "reports/REPORT.md"}
