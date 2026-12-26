"""Run dbt and keep its test results next to the pipeline's own checks."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import date
from pathlib import Path

import pandas as pd

from pipeline import ops
from pipeline.config import ROOT, settings
from pipeline.db import connect, upsert_frame

DBT_DIR = ROOT / "dbt"


def run_dbt(day: date, *, full_refresh: bool = False) -> None:
    """Build and test every model. A failing test stops the models that depend on it, and fails the step."""
    command = [str(Path(sys.executable).with_name("dbt")), "build", "--vars", json.dumps({"business_date": str(day)})]
    if full_refresh:
        command.append("--full-refresh")
    results = Path(os.environ.get("DBT_TARGET_PATH", DBT_DIR / "target")) / "run_results.json"
    with ops.step("dbt", day) as result:
        results.unlink(missing_ok=True)  # never mistake the results of an earlier run for this one's
        finished = subprocess.run([*command, "--quiet"], cwd=DBT_DIR, check=False)
        outcomes = json.loads(results.read_text(encoding="utf-8"))["results"] if results.exists() else []
        _save_tests(day, outcomes)
        failed = [o["unique_id"] for o in outcomes if o["status"] in ("error", "fail")]
        result.read = result.written = sum(o["unique_id"].startswith("model.") for o in outcomes)
        tests = sum(o["unique_id"].startswith(("test.", "unit_test.")) for o in outcomes)
        result.message = f"{result.written} models, {tests} tests"
        if finished.returncode:
            raise RuntimeError(f"dbt build failed: {', '.join(failed) or 'see the dbt log'}")


def _save_tests(day: date, outcomes: list[dict]) -> None:
    rows = [
        {
            "business_date": day,
            "check_name": o["unique_id"].split(".")[2],
            "origin": "dbt",
            "severity": "warn" if o["status"] == "warn" else "error",
            "passed": o["status"] in ("pass", "success"),
            "observed": f"{o['failures']} failing rows" if o.get("failures") else o["status"],
            "expected": "0 failing rows",
        }
        for o in outcomes
        if o["unique_id"].startswith(("test.", "unit_test.")) and o["status"] != "skipped"
    ]
    if rows:
        with connect(settings().dwh_dsn) as conn:
            upsert_frame(conn, pd.DataFrame(rows), "ops.dq_results", ["business_date", "check_name"], update=True)
