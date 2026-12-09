"""SparkSession factory that works both locally (delta-spark pip) and on Databricks."""
from __future__ import annotations

import logging
import os

from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger(__name__)

_SPARK: SparkSession | None = None


def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def cache(df: DataFrame) -> DataFrame:
    """df.cache() where supported. Serverless compute (Spark Connect, e.g. Databricks Free Edition)
    may reject persist; the pipeline is correct without caching, only slower, so fall back to df."""
    try:
        return df.cache()
    except Exception as e:  # noqa: BLE001 - any persist error is non-fatal
        log.info("caching not available here (%s); continuing without it", type(e).__name__)
        return df


def unpersist(*dfs: DataFrame) -> None:
    for df in dfs:
        try:
            df.unpersist()
        except Exception:  # noqa: BLE001
            pass


def get_spark(app_name: str = "f1-strategy-lab") -> SparkSession:
    global _SPARK
    if _SPARK is not None:
        return _SPARK
    if on_databricks():
        _SPARK = SparkSession.builder.getOrCreate()
    else:
        import sys

        from delta import configure_spark_with_delta_pip

        # Python UDF workers must run the same interpreter as the driver;
        # otherwise Spark may pick whatever `python3` is first on PATH.
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

        builder = (
            SparkSession.builder.appName(app_name)
            .master(os.environ.get("F1LAB_SPARK_MASTER", "local[*]"))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.driver.memory", os.environ.get("F1LAB_DRIVER_MEMORY", "6g"))
            .config("spark.sql.shuffle.partitions", os.environ.get("F1LAB_SHUFFLE_PARTITIONS", "16"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        )
        _SPARK = configure_spark_with_delta_pip(builder).getOrCreate()
        _SPARK.sparkContext.setLogLevel("WARN")
    return _SPARK
