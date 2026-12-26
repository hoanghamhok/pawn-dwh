"""Checks that compare the warehouse with its sources. dbt tests look inside the warehouse; these look across.

A failed check of severity "error" stops the pipeline. A failed "warn" only raises an alert, because it can have an
innocent explanation, such as a holiday.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

import pandas as pd
import psycopg

from pipeline import ops
from pipeline.config import settings
from pipeline.db import connect, upsert_frame
from pipeline.extract_oltp import TABLES

KEYS = {"branches": "branch_id", "products": "product_code", "customers": "customer_id", "contracts": "contract_id",
        "installments": "(contract_id, installment_no)", "payments": "payment_id"}
MAX_REJECT_RATE = 0.02
VOLUME_TOLERANCE = 0.6  # warn when a day has 60% fewer or more rows than usual


@dataclass
class Check:
    name: str
    passed: bool
    observed: object
    expected: object
    severity: str = "error"


def check_raw(day: date) -> None:
    """After loading, before dbt: did everything arrive, and does the day look normal?"""
    end = day + timedelta(days=1)
    with ops.step("check_raw", day) as result, connect(settings().oltp_dsn) as src, connect(settings().dwh_dsn) as dwh:
        checks = [_same_row_count(src, dwh, table, end) for table in TABLES]
        checks.append(_reject_rate(dwh, day))
        checks.append(_price_coverage(dwh, day))
        checks += [c for table in ("contracts", "payments", "app_events") if (c := _usual_volume(dwh, table, day))]
        _report(dwh, day, checks, result)


def check_marts(day: date) -> None:
    """After dbt: does the money in the reports equal the money in the source system?"""
    end = day + timedelta(days=1)
    with (ops.step("check_marts", day) as result, connect(settings().oltp_dsn) as src,
          connect(settings().dwh_dsn) as dwh):
        checks = [
            _same_total(
                "principal_lent", src, "select sum(principal) from contracts where created_at < %s",
                dwh, "select sum(principal) from marts.fct_disbursement where disbursed_date < %s", end),
            _same_total(
                "money_collected",
                src, "select sum(amount) from payments where status = 'POSTED' and paid_at < %s",
                dwh, "select sum(amount) from marts.fct_payment where paid_date < %s", end),
            _same_total(
                "written_off", src, "select sum(written_off_amount) from contracts where closed_date < %s",
                dwh, "select sum(written_off_amount) from marts.fct_disbursement where closed_date < %s", end),
        ]
        _report(dwh, day, checks, result)


def _same_row_count(src: psycopg.Connection, dwh: psycopg.Connection, table: str, end: date) -> Check:
    # Rows created later are ignored, so the check also holds when an old day is run again.
    expected = _value(src, f"select count(*) from {table} where created_at < %s", end)
    observed = _value(dwh, f"select count(distinct {KEYS[table]}) from raw.{table} where created_at < %s", end)
    return Check(f"same_rows_{table}", observed == expected, observed, expected)


def _same_total(name: str, src: psycopg.Connection, src_sql: str, dwh: psycopg.Connection, dwh_sql: str,
                end: date) -> Check:
    expected, observed = _value(src, src_sql, end) or 0, _value(dwh, dwh_sql, end) or 0
    return Check(f"same_total_{name}", observed == expected, f"{observed:,}", f"{expected:,}")


def _reject_rate(dwh: psycopg.Connection, day: date) -> Check:
    rejected = _value(
        dwh, "select count(*) from ops.quarantine where source = 'app_events' and business_date = %s", day)
    loaded = _value(dwh, "select count(*) from raw.app_events where _batch_date = %s", day)
    rate = rejected / max(rejected + loaded, 1)
    return Check("app_event_reject_rate", rate <= MAX_REJECT_RATE, f"{rate:.2%}", f"at most {MAX_REJECT_RATE:.0%}")


def _price_coverage(dwh: psycopg.Connection, day: date) -> Check:
    priced = _value(dwh, "select count(*) from raw.market_prices where price_date = %s", day)
    models = _value(dwh, "select count(distinct model_code) from raw.market_prices")
    return Check("price_coverage", priced >= 0.8 * models, f"{priced} of {models} models", "at least 80%", "warn")


def _usual_volume(dwh: psycopg.Connection, table: str, day: date) -> Check | None:
    """Compare the day with the average of the week before. Skipped until there are three days to compare with."""
    key, column = {"contracts": ("contract_id", "disbursed_date"), "payments": ("payment_id", "paid_at::date"),
                   "app_events": ("event_id", "_batch_date")}[table]
    # distinct, because raw keeps several versions of a row
    today = _value(dwh, f"select count(distinct {key}) from raw.{table} where {column} = %s", day)
    days, usual = dwh.execute(
        f"select count(*), avg(n) from (select count(distinct {key}) as n from raw.{table}"
        f" where {column} >= %s and {column} < %s group by {column}) as per_day",
        (day - timedelta(days=7), day)).fetchone()
    if days < 3:
        return None
    passed = abs(today / float(usual) - 1) <= VOLUME_TOLERANCE
    return Check(f"usual_volume_{table}", passed, today, f"about {usual:.0f}", "warn")


def _value(conn: psycopg.Connection, query: str, *params) -> object:
    return conn.execute(query, params or None).fetchone()[0]


def _report(dwh: psycopg.Connection, day: date, checks: list[Check], result: ops.StepResult) -> None:
    frame = pd.DataFrame([
        {"business_date": day, "check_name": c.name, "origin": "pipeline", "severity": c.severity, "passed": c.passed,
         "observed": str(c.observed), "expected": str(c.expected)} for c in checks
    ])
    upsert_frame(dwh, frame, "ops.dq_results", ["business_date", "check_name"], update=True)
    dwh.commit()  # keep the results even when the step is about to fail

    failed = [c for c in checks if not c.passed]
    result.read, result.rejected = len(checks), len(failed)
    result.message = f"{len(checks) - len(failed)} of {len(checks)} checks passed"
    for c in failed:
        if c.severity == "warn":
            ops.alert("warn", c.name, f"observed {c.observed}, expected {c.expected}", day)
    if errors := [f"{c.name}: observed {c.observed}, expected {c.expected}" for c in failed if c.severity == "error"]:
        raise RuntimeError("; ".join(errors))
