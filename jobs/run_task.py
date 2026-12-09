"""Entry point for Databricks Workflows tasks: python jobs/run_task.py task <name> --profile databricks"""
import os
import sys

# Serverless does not guarantee the working directory, so locate src/ from this file's own path.
_this = globals().get("__file__") or (sys.argv[0] if sys.argv and sys.argv[0] else os.path.join(os.getcwd(), "run_task.py"))
HERE = os.path.dirname(os.path.abspath(_this))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "src"))

from f1lab.pipeline import main  # noqa: E402

if __name__ == "__main__":
    # Serverless runs this file inside IPython, where even sys.exit(0) marks the task as failed:
    # raise only on a real error.
    rc = main(sys.argv[1:])
    if rc:
        raise SystemExit(rc)
