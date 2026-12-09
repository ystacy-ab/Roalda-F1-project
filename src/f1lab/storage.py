"""Delta lake access layer (path-based locally, Unity Catalog tables on Databricks) + run state."""
from __future__ import annotations

import datetime as dt
import logging
import os
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .config import Config

log = logging.getLogger(__name__)

LAYERS = ("bronze", "silver", "gold", "ml", "analysis", "ops")


class Lake:
    def __init__(self, cfg: Config, spark: SparkSession):
        self.cfg = cfg
        self.spark = spark
        self.mode = cfg.storage_mode
        if self.mode == "catalog":
            for layer in LAYERS:
                spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{layer}")

    # ---- naming ------------------------------------------------------------
    def path(self, layer: str, name: str) -> str:
        return f"{self.cfg.lake_root}/{layer}/{name}"

    def fqn(self, layer: str, name: str) -> str:
        return f"{self.cfg.catalog}.{layer}.{name}"

    def exists(self, layer: str, name: str) -> bool:
        if self.mode == "catalog":
            return self.spark.catalog.tableExists(self.fqn(layer, name))
        return os.path.isdir(os.path.join(self.path(layer, name), "_delta_log"))

    # ---- read --------------------------------------------------------------
    def read(self, layer: str, name: str) -> DataFrame:
        if self.mode == "catalog":
            return self.spark.table(self.fqn(layer, name))
        return self.spark.read.format("delta").load(self.path(layer, name))

    def read_rounds(self, layer: str, name: str, rounds: Iterable[tuple[int, int]] | None) -> DataFrame:
        """Read a (season, round)-partitioned table, optionally restricted to some rounds."""
        df = self.read(layer, name)
        if rounds is None:
            return df
        rounds = list(rounds)
        if not rounds:
            return df.limit(0)
        cond = None
        for s, r in rounds:
            c = (F.col("season") == s) & (F.col("round") == r)
            cond = c if cond is None else cond | c
        return df.where(cond)

    # ---- write -------------------------------------------------------------
    def _writer(self, df: DataFrame, mode: str, partition_by: list[str] | None):
        w = df.write.format("delta").mode(mode).option("mergeSchema", "true")
        if partition_by:
            w = w.partitionBy(*partition_by)
        return w

    def _save(self, w, layer: str, name: str) -> None:
        if self.mode == "catalog":
            w.saveAsTable(self.fqn(layer, name))
        else:
            w.save(self.path(layer, name))

    def overwrite(self, df: DataFrame, layer: str, name: str, partition_by: list[str] | None = None) -> None:
        w = (self._writer(df, "overwrite", partition_by).option("overwriteSchema", "true")
             .option("partitionOverwriteMode", "static"))
        self._save(w, layer, name)
        log.info("wrote %s.%s (full overwrite)", layer, name)

    def overwrite_partitions(self, df: DataFrame, layer: str, name: str,
                             partition_by: list[str] = ("season", "round")) -> None:
        """Idempotent incremental write: replace only the partitions present in df."""
        partition_by = list(partition_by)
        if not self.exists(layer, name):
            self._save(self._writer(df, "overwrite", partition_by), layer, name)
        else:
            w = self._writer(df, "overwrite", None).option("partitionOverwriteMode", "dynamic")
            self._save(w, layer, name)
        log.info("wrote %s.%s (partitions %s)", layer, name, partition_by)

    def append(self, df: DataFrame, layer: str, name: str, partition_by: list[str] | None = None) -> None:
        self._save(self._writer(df, "append", partition_by), layer, name)

    def to_pandas(self, layer: str, name: str):
        return self.read(layer, name).toPandas()

    # ---- run state -------------------------------------------------------------
    def get_state(self, key: str) -> str | None:
        if not self.exists("ops", "pipeline_state"):
            return None
        rows = self.read("ops", "pipeline_state").where(F.col("key") == key).orderBy(F.col("updated_at").desc()).limit(1).collect()
        return rows[0]["value"] if rows else None

    def set_state(self, key: str, value: str) -> None:
        df = self.spark.createDataFrame([(key, value, dt.datetime.now(dt.timezone.utc))],
                                        "key string, value string, updated_at timestamp")
        self.append(df, "ops", "pipeline_state")

    # ---- incremental helpers ----------------------------------------------------------
    def log_processed(self, layer: str, rounds: Iterable[tuple[int, int]]) -> None:
        now = dt.datetime.now(dt.timezone.utc)
        rows = [(layer, int(s), int(r), now) for s, r in set(rounds)]
        if not rows:
            return
        df = self.spark.createDataFrame(rows, "layer string, season int, round int, processed_at timestamp")
        self.append(df, "ops", "processing_log")

    def dirty_rounds(self, upstream: str, downstream: str, full: bool = False) -> list[tuple[int, int]] | None:
        """Rounds processed upstream later than downstream. None means 'everything'."""
        if full or not self.exists("ops", "processing_log"):
            return None
        log_df = self.read("ops", "processing_log")
        up = log_df.where(F.col("layer") == upstream).groupBy("season", "round").agg(F.max("processed_at").alias("up"))
        down = log_df.where(F.col("layer") == downstream).groupBy("season", "round").agg(F.max("processed_at").alias("down"))
        if down.limit(1).count() == 0:
            return None
        rows = (up.join(down, ["season", "round"], "left")
                .where(F.col("down").isNull() | (F.col("up") > F.col("down")))
                .select("season", "round").collect())
        return sorted((int(r["season"]), int(r["round"])) for r in rows)
