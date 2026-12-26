"""Command line of the pipeline. Airflow, cron, CI and people all run the same commands.

    python -m pipeline init
    python -m pipeline extract --date 2026-12-01
    python -m pipeline run --from 2026-12-01 --to 2026-12-07 --simulate
"""

from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta
from pathlib import Path

from pipeline import ops
from pipeline.config import settings
from pipeline.db import connect, run_script


def init() -> None:
    with connect(settings().dwh_dsn) as conn:
        run_script(conn, Path(__file__).parent / "sql" / "warehouse.sql")


def last_loaded_day() -> date | None:
    with connect(settings().dwh_dsn) as conn:
        return conn.execute("select max(business_date) from ops.pipeline_runs"
                            " where step = 'check_marts' and status = 'success'").fetchone()[0]


def run_step(name: str, day: date, *, full_refresh: bool = False) -> None:
    # Imported on demand: starting Spark or dbt should not cost the steps that do not need them.
    if name == "extract":
        from pipeline.extract_oltp import extract
        extract(day)
    elif name == "prices":
        from pipeline.extract_prices import load_prices
        load_prices(day)
    elif name == "events":
        from pipeline.load_events import load_events
        load_events(day)
    elif name == "lake":
        from pipeline.lake import export_events
        export_events(day)
    elif name == "sessions":
        from pipeline.sessionize import build_sessions
        build_sessions(day)
    elif name == "dbt":
        from pipeline.transform import run_dbt
        run_dbt(day, full_refresh=full_refresh)
    elif name == "check-raw":
        from pipeline.quality import check_raw
        check_raw(day)
    elif name == "check-marts":
        from pipeline.quality import check_marts
        check_marts(day)
    elif name == "brief":
        from pipeline.brief import write_brief
        write_brief(day)


STEPS = ("extract", "prices", "events", "lake", "sessions", "check-raw", "dbt", "check-marts", "brief")


def main() -> None:
    parser = argparse.ArgumentParser(prog="pipeline", description="Load the lending warehouse.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init", help="create the landing zone and the operational tables")
    commands.add_parser("last-day", help="print the last day that was loaded completely, if any")
    for name in STEPS:
        one = commands.add_parser(name, help=f"run only the {name} step")
        one.add_argument("--date", type=date.fromisoformat, required=True)
        one.add_argument("--full-refresh", action="store_true", help="dbt: rebuild incremental models from scratch")
    run = commands.add_parser("run", help="run every step, day by day")
    run.add_argument("--from", dest="start", type=date.fromisoformat, required=True)
    run.add_argument("--to", dest="end", type=date.fromisoformat, required=True)
    run.add_argument("--simulate", action="store_true", help="first let the fake source systems live through each day")
    alert = commands.add_parser("alert", help="record an alert (used by Airflow when a task fails)")
    alert.add_argument("--source", required=True)
    alert.add_argument("--message", required=True)
    alert.add_argument("--date", type=date.fromisoformat)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    if args.command == "init":
        init()
    elif args.command == "last-day":
        print(last_loaded_day() or "")
    elif args.command == "alert":
        ops.alert("error", args.source, args.message, args.date)
    elif args.command == "run":
        day = args.start
        while day <= args.end:
            if args.simulate:
                from simulator import events, oltp
                oltp.replay(day, after=day - timedelta(days=1))
                events.emit(day)
            for name in STEPS:
                try:
                    run_step(name, day)
                except Exception as error:
                    ops.alert("error", name, f"{name} failed for {day}: {error}", day)
                    raise
            day += timedelta(days=1)
    else:
        run_step(args.command, args.date, full_refresh=args.full_refresh)


if __name__ == "__main__":
    main()
