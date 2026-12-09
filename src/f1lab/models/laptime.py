"""Lap-time model (Spark ML gradient-boosted trees).

Target: lap time relative to the race's median fuel-corrected clean lap (``lap_time_s - session_ref_s``),
so one model serves every circuit. Features describe the car state and conditions known before the lap:
compound, tyre age, fuel load, race progress, track/air temperature, humidity, the team's qualifying gap
(car pace proxy known before the race), circuit and regulation era.

Evaluation is time-based: train on seasons before the latest stable-era season, test on that season
(e.g. train 2018-2024 / test 2025), and separately report how the model transfers to the 2026
regulations. Baselines: predict 0 (race median) and per-compound/tyre-age means.

Outputs: ml.laptime_metrics, ml.laptime_feature_importance, ml.laptime_predictions,
saved model at {lake_root}/models/laptime_gbt (MLflow run too when MLflow is available).
"""
from __future__ import annotations

import logging

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from ..config import Config
from ..storage import Lake
from ..spark import cache, unpersist

log = logging.getLogger(__name__)

CAT = ["compound", "circuit_id", "regulation_era"]
NUM = ["tyre_life", "fuel_kg", "race_progress", "track_temp_c", "air_temp_c", "humidity", "quali_gap_pct", "stint_lap", "fresh"]


def _dataset(lake: Lake):
    return (lake.read("gold", "lap_features")
            .where((F.col("session") == "R") & F.col("is_clean") & F.col("compound").isin("SOFT", "MEDIUM", "HARD"))
            .withColumn("target", F.col("lap_time_s") - F.col("session_ref_s"))
            .where(F.col("target").between(-6, 10))
            .withColumn("fresh", F.coalesce(F.col("fresh_tyre").cast("double"), F.lit(1.0)))
            .withColumn("quali_gap_pct", F.coalesce(F.col("quali_gap_pct"), F.lit(1.5)))
            .where(F.col("tyre_life").isNotNull() & F.col("fuel_kg").isNotNull())
            .withColumn("tyre_life", F.col("tyre_life").cast("double"))
            .withColumn("stint_lap", F.col("stint_lap").cast("double"))
            .fillna({"track_temp_c": 35.0, "air_temp_c": 25.0, "humidity": 50.0, "race_progress": 0.5,
                     "circuit_id": "unknown", "regulation_era": "unknown"})
            .select("season", "round", "driver", "lap_number", "team", *CAT, *NUM, "target"))


def _pipeline(cfg: Config) -> Pipeline:
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CAT]
    vec = VectorAssembler(inputCols=[f"{c}_idx" for c in CAT] + NUM, outputCol="features", handleInvalid="keep")
    gbt = GBTRegressor(featuresCol="features", labelCol="target", maxIter=int(cfg.get("models.gbt_max_iter", 60)),
                       maxDepth=int(cfg.get("models.gbt_max_depth", 6)), maxBins=128, stepSize=0.1, subsamplingRate=0.8, seed=7)
    return Pipeline(stages=idx + [vec, gbt])


def _metrics(pred, split: str, model: str) -> list[tuple]:
    ev = RegressionEvaluator(labelCol="target", predictionCol="prediction")
    n = pred.count()
    if n == 0:
        return []
    return [(model, split, m, float(ev.setMetricName(m).evaluate(pred)), n) for m in ("mae", "rmse", "r2")]


def train_laptime_model(cfg: Config, lake: Lake, full: bool = False) -> dict:
    data = cache(_dataset(lake))
    seasons = sorted(r["season"] for r in data.select("season").distinct().collect())
    stable = [s for s in seasons if cfg.era_of(s) != cfg.era_of(seasons[-1])] or seasons
    test_season = stable[-1] if len(stable) > 1 else seasons[-1]
    train = data.where(F.col("season") < test_season)
    test = data.where(F.col("season") == test_season)
    newreg = data.where(F.col("season") > test_season)
    log.info("lap-time model: train %s-%s, test %s, regulation-transfer %s", seasons[0], test_season - 1, test_season,
             [s for s in seasons if s > test_season])

    model = _pipeline(cfg).fit(train)
    rows = []
    preds = {}
    for split, df in [("train", train), ("test", test), ("new_regulations", newreg)]:
        p = cache(model.transform(df))
        preds[split] = p
        rows += _metrics(p, split, "gbt")
        # baselines
        rows += _metrics(df.withColumn("prediction", F.lit(0.0)), split, "baseline_race_median")
        means = train.groupBy("compound", "tyre_life").agg(F.avg("target").alias("prediction"))
        rows += _metrics(df.join(means, ["compound", "tyre_life"], "left").fillna(0.0, ["prediction"]), split, "baseline_compound_age")

    metrics = lake.spark.createDataFrame(rows, "model string, split string, metric string, value double, n long") \
        .withColumn("test_season", F.lit(test_season))
    lake.overwrite(metrics, "ml", "laptime_metrics")

    gbt = model.stages[-1]
    names = [f"{c}" for c in CAT] + NUM
    imp = [(n, float(v)) for n, v in zip(names, gbt.featureImportances.toArray())]
    lake.overwrite(lake.spark.createDataFrame(imp, "feature string, importance double"), "ml", "laptime_feature_importance")

    out = (preds["test"].unionByName(preds["new_regulations"])
           .select("season", "round", "driver", "lap_number", "compound", "tyre_life", "fuel_kg", "target", "prediction")
           .withColumn("residual", F.col("target") - F.col("prediction")))
    lake.overwrite(out, "ml", "laptime_predictions", ["season"])

    # partial dependence on fuel load: learned seconds per kg vs the assumed constant
    sample = cache(test.limit(5000))
    pd_rows = []
    for fuel in (0.0, 20.0, 40.0, 60.0, 80.0, 100.0):
        v = model.transform(sample.withColumn("fuel_kg", F.lit(fuel))).agg(F.avg("prediction")).collect()[0][0]
        pd_rows.append(("fuel_kg", fuel, float(v)))
    for life in (1, 5, 10, 15, 20, 25, 30, 35, 40):
        for comp in ("SOFT", "MEDIUM", "HARD"):
            v = model.transform(sample.withColumn("tyre_life", F.lit(float(life))).withColumn("compound", F.lit(comp))) \
                .agg(F.avg("prediction")).collect()[0][0]
            pd_rows.append((f"tyre_life_{comp}", float(life), float(v)))
    lake.overwrite(lake.spark.createDataFrame(pd_rows, "feature string, value double, avg_prediction double"),
                   "ml", "laptime_partial_dependence")

    path = f"{cfg.lake_root}/models/laptime_gbt"
    model.write().overwrite().save(path)
    try:  # MLflow tracking is available on Databricks; optional locally
        import mlflow

        with mlflow.start_run(run_name="laptime_gbt"):
            for m, split, metric, value, n in rows:
                if m == "gbt":
                    mlflow.log_metric(f"{split}_{metric}", value)
            mlflow.log_params({"test_season": test_season, "max_iter": cfg.get("models.gbt_max_iter"),
                               "max_depth": cfg.get("models.gbt_max_depth")})
    except Exception:  # pragma: no cover
        pass
    for p in preds.values():
        unpersist(p)
    unpersist(data)
    summary = {f"{s}_{m}": round(v, 3) for mod, s, m, v, n in rows if mod == "gbt" and m in ("mae", "r2")}
    return summary
