"""The whole pipeline on a small company, compared with a calculation that shares no code with the SQL models.

The simulator knows what really happened. From that, the functions at the end of this file work out what the
warehouse should say, one loan and one instalment at a time.
"""

import json
from contextlib import contextmanager
from datetime import date, timedelta

import pandas as pd
import psycopg
import pytest

from pipeline.__main__ import STEPS, run_step
from pipeline.config import event_file, settings
from pipeline.db import connect, query_frame
from simulator import events, oltp, world

HISTORY, LAST = date(2026, 11, 30), date(2026, 12, 5)
MISSED = [date(2026, 12, d) for d in (1, 2, 3, 4)]
MARTS = ("dim_branch", "dim_customer", "dim_date", "dim_product", "fct_application", "fct_disbursement",
         "fct_loan_daily", "fct_payment", "mart_app_funnel_daily", "mart_cashflow_daily", "mart_portfolio_daily",
         "mart_vintage")


@pytest.fixture(scope="module")
def loaded(warehouse, price_provider) -> int:
    """The history, then four days on which the pipeline did not run, then a normal day.

    Returns a customer who borrowed long ago and whose income changed on the last day.
    """
    oltp.replay(HISTORY)
    for name in STEPS:
        run_step(name, HISTORY)

    for day in [*MISSED, LAST]:
        oltp.replay(day, after=day - timedelta(days=1))
        events.emit(day)
    with connect(settings().oltp_dsn) as source:
        customer = source.execute(
            "update customers set monthly_income = 99000000, updated_at = '2026-12-05 10:00' where customer_id ="
            " (select min(customer_id) from customers where updated_at < '2026-01-01') returning customer_id"
        ).fetchone()[0]
    # Kafka would deliver everything that piled up during the outage in one go, so do the same with the files.
    event_file(LAST).write_bytes(b"".join(event_file(day).read_bytes() for day in [*MISSED, LAST]))
    for name in STEPS:
        run_step(name, LAST)
    return customer


def test_balances_match_a_loan_by_loan_calculation(loaded, dwh):
    days = [d.date() for d in [*pd.date_range("2025-07-31", HISTORY, freq="ME"), *pd.date_range("2026-11-01", LAST)]]
    actual = query_frame(
        dwh, "select contract_id, snapshot_date, outstanding_principal, overdue_amount, days_past_due"
             " from marts.fct_loan_daily")
    actual[["outstanding_principal", "overdue_amount"]] = (
        actual[["outstanding_principal", "overdue_amount"]].astype("int64"))
    expected = true_balances(sorted(set(days)))
    keys = ["contract_id", "snapshot_date"]
    # The comparison only means something when the difficult cases occur. One is a payment made just before the outage
    # and reversed during it: the last day that was loaded then has to be corrected as well.
    payments = truth("payments")
    reversed_later = (payments.paid_at.dt.date == HISTORY) & (payments.updated_at.dt.date > HISTORY)
    assert payments[reversed_later].contract_id.isin(expected[expected.snapshot_date == HISTORY].contract_id).any()
    assert (expected.days_past_due > 90).any()
    assert len(expected) > 5000
    pd.testing.assert_frame_equal(
        actual.sort_values(keys, ignore_index=True), expected.sort_values(keys, ignore_index=True), check_dtype=False)


def test_losses_by_month_of_disbursement_match(loaded, dwh):
    actual = query_frame(
        dwh, "select cohort_month, sum(late_principal + written_off)::bigint as bad, sum(disbursed)::bigint as lent"
             " from marts.mart_vintage where snapshot_date = %s group by 1 order by 1", (HISTORY,))
    contracts = truth("contracts")
    contracts = contracts[contracts.disbursed_date <= pd.Timestamp(HISTORY)]
    late = true_balances([HISTORY]).query("days_past_due > 30").set_index("contract_id").outstanding_principal
    lost = contracts.written_off_amount.where(contracts.closed_date <= pd.Timestamp(HISTORY), 0)
    contracts = contracts.assign(bad=lost + contracts.contract_id.map(late).fillna(0))
    expected = contracts.groupby(contracts.disbursed_date.dt.to_period("M"))[["bad", "principal"]].sum()
    assert actual.bad.tolist() == expected.bad.tolist()
    assert actual.lent.tolist() == expected.principal.tolist()


def test_visits_match_a_plain_count(loaded, dwh):
    sent = [m.value for day in [*MISSED, LAST] for m in events.for_day(day) if m.kind == "valid"]
    log = pd.DataFrame(map(json.loads, sent)).drop_duplicates("event_id")
    log["at"] = pd.to_datetime(log.event_time)
    log = log.sort_values(["device_id", "at"])
    quiet = log.groupby("device_id")["at"].diff()
    visits = log.groupby((quiet.isna() | (quiet > pd.Timedelta(minutes=30))).cumsum())["at"].agg(["min", "count"])
    expected = visits.groupby(visits["min"].dt.date)["count"].agg(["size", "sum"])
    stored = dwh.execute("select session_date, count(*), sum(event_count) from raw.app_sessions group by 1 order by 1")
    assert stored.fetchall() == list(expected.itertuples(name=None))
    assert set(MISSED) < set(expected.index)


def test_an_old_loan_keeps_the_income_the_customer_had_then(loaded, dwh):
    versions = dwh.execute("select monthly_income, is_current from marts.dim_customer where customer_id = %s"
                           " order by valid_from", (loaded,)).fetchall()
    assert versions[-1] == (99_000_000, True)
    assert len(versions) == 2

    at_disbursement = dwh.execute(
        "select distinct c.monthly_income from marts.fct_disbursement as f join marts.dim_customer as c"
        " using (customer_key) where c.customer_id = %s", (loaded,)).fetchall()
    assert at_disbursement == [(versions[0][0],)]


def test_days_without_a_run_are_caught_up(loaded, dwh):
    for column, table in (("disbursed_date", "fct_disbursement"), ("snapshot_date", "fct_loan_daily")):
        days = dwh.execute(f"select distinct {column} from marts.{table} where {column} > %s order by 1", (HISTORY,))
        assert [d for d, in days] == [*MISSED, LAST]


def test_running_the_day_again_from_scratch_changes_nothing(loaded, dwh):
    before = checksums(dwh)
    for name in STEPS:
        run_step(name, LAST, full_refresh=True)
    assert checksums(dwh) == before


def test_analysts_see_the_marts_but_no_personal_data(loaded, dwh):
    dwh.execute("set role analyst")
    assert dwh.execute("select count(*) from marts.dim_customer").fetchone()[0] > 0
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        dwh.execute("select full_name from raw.customers")
    dwh.execute("reset role")

    columns = {r[0] for r in dwh.execute("select column_name from information_schema.columns"
                                         " where table_schema in ('marts', 'intermediate')")}
    assert not columns & {"full_name", "national_id", "phone", "address"}


def test_a_lost_row_stops_the_pipeline_before_dbt(loaded, dwh):
    payment = dwh.execute("select max(payment_id) from raw.payments").fetchone()[0]
    with (tampering(dwh, "raw.payments", f"delete from raw.payments where payment_id = {payment}"),
          pytest.raises(RuntimeError, match="same_rows_payments")):
        run_step("check-raw", LAST)
    failed = dwh.execute("select passed from ops.dq_results where business_date = %s and check_name = %s",
                         (LAST, "same_rows_payments")).fetchone()
    assert failed == (False,)


def test_an_amount_that_differs_from_the_source_stops_the_pipeline(loaded, dwh):
    with (tampering(dwh, "marts.fct_payment", "update marts.fct_payment set amount = amount + 1 where payment_id = 1"),
          pytest.raises(RuntimeError, match="same_total_money_collected")):
        run_step("check-marts", LAST)
    run_step("check-marts", LAST)


# --- helpers ----------------------------------------------------------------------------------------


@contextmanager
def tampering(conn, table: str, statement: str):
    """Damage a table, and put the original rows back afterwards."""
    conn.execute(f"create temp table original as select * from {table}")
    try:
        assert conn.execute(statement).rowcount >= 1
        yield
    finally:
        conn.execute(f"truncate {table}")
        conn.execute(f"insert into {table} select * from original")
        conn.execute("drop table original")


def checksums(conn) -> dict[str, str]:
    return {t: conn.execute(f"select md5(string_agg(r::text, '|' order by r::text)) from marts.{t} as r").fetchone()[0]
            for t in MARTS}


def truth(table: str) -> pd.DataFrame:
    """What the source system contains at the end of the last day."""
    until = pd.Timestamp(LAST) + pd.Timedelta(hours=23, minutes=59, seconds=59)
    return world.build(settings().sim_seed, settings().sim_scale).changes(table, oltp.BEGINNING, until)


def true_balances(days: list[date]) -> pd.DataFrame:
    schedules = {c: list(rows[["due_date", "principal_due", "interest_due", "fee_due"]].itertuples(index=False))
                 for c, rows in truth("installments").sort_values("installment_no").groupby("contract_id")}
    payments = {c: list(zip(rows.paid_at.dt.date, rows.amount, strict=True))
                for c, rows in truth("payments").query("status == 'POSTED'").groupby("contract_id")}
    found = []
    for loan in truth("contracts").itertuples():
        for day in days:
            today = pd.Timestamp(day)
            if loan.disbursed_date > today or loan.closed_date <= today:  # a comparison with NaT is False
                continue
            paid = sum(amount for paid_on, amount in payments.get(loan.contract_id, []) if paid_on <= day)
            found.append((loan.contract_id, day, *balance(loan.principal, schedules[loan.contract_id], paid, day)))
    return pd.DataFrame(found, columns=["contract_id", "snapshot_date", "outstanding_principal", "overdue_amount",
                                        "days_past_due"])


def balance(owed: int, schedule: list, paid: int, day: date) -> tuple[int, int, int]:
    """Money pays the oldest instalment first, and within it the fee, then the interest, then the principal."""
    overdue, late_since = 0, None
    for line in schedule:
        total = line.principal_due + line.interest_due + line.fee_due
        covered = min(paid, total)
        paid -= covered
        owed -= max(0, covered - line.fee_due - line.interest_due)
        if line.due_date.date() < day and covered < total:
            overdue += total - covered
            late_since = late_since or line.due_date.date()
    return owed, overdue, (day - late_since).days if late_since else 0
