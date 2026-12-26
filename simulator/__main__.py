"""python -m simulator bootstrap --until 2026-11-30
python -m simulator day --date 2026-12-01"""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from simulator import events, oltp


def main() -> None:
    parser = argparse.ArgumentParser(prog="simulator", description="Drive the fake source systems.")
    commands = parser.add_subparsers(dest="command", required=True)
    bootstrap = commands.add_parser("bootstrap", help="load the history up to and including a day")
    bootstrap.add_argument("--until", type=date.fromisoformat, required=True)
    day = commands.add_parser("day", help="play one more day: database changes and app events")
    day.add_argument("--date", type=date.fromisoformat, required=True)
    args = parser.parse_args()

    if args.command == "bootstrap":
        print("rows changed:", oltp.replay(args.until))
    else:
        print("rows changed:", oltp.replay(args.date, after=args.date - timedelta(days=1)))
        print("events sent:", events.emit(args.date))


if __name__ == "__main__":
    main()
