"""Replay the generated business into the core lending database."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd

from pipeline.config import settings
from pipeline.db import connect, run_script, upsert_frame
from simulator import world

# Parents before children, because of the foreign keys.
TABLES = {
    "branches": ["branch_id"],
    "products": ["product_code"],
    "customers": ["customer_id"],
    "contracts": ["contract_id"],
    "installments": ["contract_id", "installment_no"],
    "payments": ["payment_id"],
}
BEGINNING = pd.Timestamp("1900-01-01")


def replay(until: date, after: date | None = None) -> dict[str, int]:
    """Apply everything that happened after the end of day `after`, up to the end of day `until`."""
    cfg = settings()
    business = world.build(cfg.sim_seed, cfg.sim_scale)
    start = BEGINNING if after is None else _end_of_day(after)
    changed = {}
    with connect(cfg.oltp_dsn) as conn:
        run_script(conn, Path(__file__).with_name("oltp.sql"))
        for table, key in TABLES.items():
            rows = business.changes(table, start, _end_of_day(until))
            changed[table] = upsert_frame(conn, rows, table, key, update=True)
    return changed


def _end_of_day(day: date) -> pd.Timestamp:
    return pd.Timestamp(day) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
