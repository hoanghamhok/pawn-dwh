"""The simulated business has to add up, or it could not serve as the answer key for the other tests."""

from itertools import pairwise

import pandas as pd
import pytest

from simulator import world
from simulator.oltp import BEGINNING, TABLES

UNTIL = pd.Timestamp("2026-12-31 23:59:59")


@pytest.fixture(scope="module")
def business():
    return world.build(88, 0.05)


def test_a_closed_contract_owes_nothing(business):
    contracts = business.changes("contracts", BEGINNING, UNTIL).set_index("contract_id")
    lines = business.changes("installments", BEGINNING, UNTIL)
    due = lines[["principal_due", "interest_due", "fee_due"]].sum(axis=1).groupby(lines.contract_id).sum()
    payments = business.changes("payments", BEGINNING, UNTIL).query("status == 'POSTED'")
    paid = payments.groupby("contract_id").amount.sum().reindex(contracts.index, fill_value=0)
    closed = contracts.status != "ACTIVE"
    assert closed.sum() > 100
    assert (due[closed] == paid[closed] + contracts.written_off_amount[closed]).all()


def test_the_instalments_repay_exactly_the_principal(business):
    contracts = business.changes("contracts", BEGINNING, UNTIL).set_index("contract_id")
    lines = business.changes("installments", BEGINNING, UNTIL)
    assert (lines.groupby("contract_id").principal_due.sum() == contracts.principal).all()


@pytest.mark.parametrize("table", TABLES)
def test_replaying_day_by_day_ends_in_the_same_state(business, table):
    """Applying each day's changes in turn must give what a single jump to the last day gives."""
    middle, key = UNTIL - pd.Timedelta(days=30), TABLES[table]
    steps = [BEGINNING, middle, *pd.date_range(middle + pd.Timedelta(days=1), UNTIL)]
    changes = [business.changes(table, a, b) for a, b in pairwise(steps)]
    replayed = pd.concat(changes).drop_duplicates(key, keep="last").sort_values(key, ignore_index=True)
    at_once = business.changes(table, BEGINNING, UNTIL).sort_values(key, ignore_index=True)
    pd.testing.assert_frame_equal(replayed, at_once)
