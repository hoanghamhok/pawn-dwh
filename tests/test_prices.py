"""Reading and cleaning the price API."""

from datetime import date

import pandas as pd
import pytest

from pipeline.extract_prices import clean, fetch
from simulator import price_api, world

NOTHING_KNOWN = pd.DataFrame(columns=["model_code", "price_date", "price"])


def api_rows(*prices, model="PHONE", start="2026-12-01"):
    days = pd.date_range(start, periods=len(prices))
    return pd.DataFrame({"model_code": model, "price_date": days.strftime("%Y-%m-%d"), "price": list(prices),
                         "currency": "VND"})


def test_prices_sent_as_text_are_understood():
    prices, rejects = clean(api_rows(20_000_000, "20,100,000"), NOTHING_KNOWN)
    assert prices.price.tolist() == [20_000_000, 20_100_000]
    assert not rejects


def test_missing_prices_and_outliers_are_set_aside_and_every_row_is_accounted_for():
    fetched = api_rows(20_000_000, None, 0, 200_000_000, 20_200_000)
    prices, rejects = clean(fetched, NOTHING_KNOWN)
    assert prices.price.tolist() == [20_000_000, 20_200_000]
    assert [reason for _, reason, _ in rejects] == ["missing price", "missing price", "price outlier"]
    assert len(prices) + len(rejects) == len(fetched)


def test_an_outlier_is_recognised_by_comparing_with_earlier_days():
    known = pd.DataFrame({"model_code": "PHONE", "price_date": pd.to_datetime(["2026-11-29", "2026-11-30"]),
                          "price": [20_000_000, 20_100_000]})
    prices, rejects = clean(api_rows(200_000_000), known)
    assert prices.empty
    assert rejects[0][:2] == ("PHONE|2026-12-01", "price outlier")


def test_rows_repeated_on_the_next_page_count_once():
    prices, _ = clean(pd.concat([api_rows(20_000_000), api_rows(20_000_000)]), NOTHING_KNOWN)
    assert len(prices) == 1


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (date(2026, 3, 1), date(2026, 4, 28)),  # one page answers 429 first
        (date(2026, 1, 1), date(2026, 2, 28)),  # one page answers 503 first
    ],
)
def test_every_page_is_read_even_when_the_api_refuses_a_request(price_provider, start, end):
    price_api._already_failed.clear()
    rows = fetch(start, end)
    assert price_api._already_failed  # otherwise the test would prove nothing
    expected = world.prices(88).loc[str(start):str(end)].size
    assert len({(r["model_code"], r["price_date"]) for r in rows}) == expected
