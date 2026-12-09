"""Entry point for Databricks Workflows tasks: python jobs/run_task.py task <name> --profile databricks"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "src"))

from f1lab.pipeline import main  # noqa: E402

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
