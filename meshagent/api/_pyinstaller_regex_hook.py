"""PyInstaller runtime hook: dispatch regex workers before app startup."""

# Keep these stdlib modules in the bundle for the worker loaded as data.
import json  # noqa: F401
import re  # noqa: F401
import runpy
import sys
from pathlib import Path

sys.__dict__["_meshagent_regex_worker_enabled"] = True
if sys.argv[1:] == ["--meshagent-regex-worker"]:
    runpy.run_path(
        str(Path(sys.__dict__["_MEIPASS"]) / "meshagent/api/_regex_worker.py"),
        run_name="__main__",
    )
    raise SystemExit(0)
