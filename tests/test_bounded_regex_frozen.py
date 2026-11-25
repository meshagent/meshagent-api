"""Exercise the shipped dispatcher and helpers inside a real frozen executable."""

from pathlib import Path
import subprocess
import sys

import pytest


_PROBE = """
import asyncio
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import types

assert not sys.argv[1:], "regex child reached application startup"
api_dir = Path(__file__).parent / "meshagent" / "api"
# Isolate the stdlib-only worker from unrelated optional SDK dependencies.
for name in ["meshagent", "meshagent.api"]:
    module = types.ModuleType(name)
    module.__path__ = [str(api_dir)]
    sys.modules[name] = module
for name in ["_regex_worker", "bounded_regex"]:
    full_name = "meshagent.api." + name
    spec = importlib.util.spec_from_file_location(full_name, api_dir / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    sys.modules[full_name] = module
    spec.loader.exec_module(module)

bounded = sys.modules["meshagent.api.bounded_regex"]
assert bounded.matching_indices(r"(?P<x>foo) (?P=x)", ["foo foo", "other"]) == [0]
assert asyncio.run(bounded.matching_indices_async("ready", ["ready"])) == [0]
try:
    bounded.matching_indices(r"(a+)+$", ["a" * 128 + "!"])
except bounded.RegexLimitError as error:
    assert "time limit" in str(error)
else:
    raise AssertionError("frozen regex worker did not time out")
assert bounded.matching_indices("again", ["again"]) == [0]
print("frozen sync, async, deadline and recovery checks passed")
"""


def test_frozen_regex_worker(tmp_path):
    pytest.importorskip("PyInstaller")
    api_dir = Path(__file__).resolve().parents[1] / "meshagent/api"
    probe = tmp_path / "probe.py"
    probe.write_text(_PROBE)
    build = subprocess.run(
        [
            sys.executable,
            "-m",
            "PyInstaller",
            "--noconfirm",
            "--clean",
            "--onedir",
            "--name",
            "regex-probe",
            "--runtime-hook",
            str(api_dir / "_pyinstaller_regex_hook.py"),
            "--add-data",
            f"{api_dir / '_regex_worker.py'}:meshagent/api",
            "--add-data",
            f"{api_dir / 'bounded_regex.py'}:meshagent/api",
            "--distpath",
            str(tmp_path / "dist"),
            "--workpath",
            str(tmp_path / "build"),
            "--specpath",
            str(tmp_path),
            str(probe),
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert build.returncode == 0, build.stdout + build.stderr
    name = "regex-probe.exe" if sys.platform == "win32" else "regex-probe"
    run = subprocess.run(
        [str(tmp_path / "dist/regex-probe" / name)],
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert run.returncode == 0, run.stdout + run.stderr
    assert "deadline and recovery checks passed" in run.stdout
