"""Entry point for Databricks Workflows tasks: python jobs/run_task.py task <name> --profile databricks"""
import os
import shutil
import sys
import tempfile

# Serverless does not guarantee the working directory, so locate src/ from this file's own path.
_this = globals().get("__file__") or (sys.argv[0] if sys.argv and sys.argv[0] else os.path.join(os.getcwd(), "run_task.py"))
HERE = os.path.dirname(os.path.abspath(_this))
SRC = os.path.join(os.path.dirname(HERE), "src")
sys.path.insert(0, SRC)

from f1lab.pipeline import main  # noqa: E402


def _ship_package_to_workers() -> None:
    """sys.path only affects the driver. Python UDFs (applyInPandas in the tyre model, strategy and
    analysis) run in separate worker processes that must import f1lab too, so on serverless
    (Spark Connect) upload the package as a zip artifact."""
    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
        return
    try:
        from f1lab.spark import get_spark

        zip_path = shutil.make_archive(os.path.join(tempfile.mkdtemp(), "f1lab"), "zip", SRC, "f1lab")
        get_spark().addArtifacts(zip_path, pyfile=True)
    except Exception as e:  # noqa: BLE001 - tasks without UDFs still work without it
        print(f"could not ship f1lab to Python workers: {e!r}")


if __name__ == "__main__":
    _ship_package_to_workers()
    # Serverless runs this file inside IPython, where even sys.exit(0) marks the task as failed:
    # raise only on a real error.
    rc = main(sys.argv[1:])
    if rc:
        raise SystemExit(rc)
