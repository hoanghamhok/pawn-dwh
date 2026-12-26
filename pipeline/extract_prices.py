"""Load daily collateral prices from the market price API."""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from pipeline import ops
from pipeline.config import settings
from pipeline.db import connect, query_frame, upsert_frame

HISTORY_START = date(2025, 7, 1)
MAX_JUMP = 0.40  # a price this far from its recent median is a typing error, not a market move


def load_prices(day: date) -> None:
    with ops.step("prices", day) as result, connect(settings().dwh_dsn) as conn:
        last = conn.execute("select max(price_date) from raw.market_prices").fetchone()[0]
        start = min(last + timedelta(days=1), day) if last else HISTORY_START
        fetched = pd.DataFrame(fetch(start, day))
        if fetched.empty:
            raise RuntimeError(f"the price API returned nothing for {start} to {day}")
        recent = query_frame(
            conn, "select model_code, price_date, price from raw.market_prices where price_date between %s and %s",
            (start - timedelta(days=10), start - timedelta(days=1)))
        prices, rejects = clean(fetched, recent)
        result.read = len(fetched)
        result.written = upsert_frame(conn, prices.assign(_batch_date=day), "raw.market_prices",
                                      ["model_code", "price_date"], update=True)
        result.rejected = len(rejects)
        ops.quarantine(conn, "price_api", day, rejects)


def fetch(start: date, end: date) -> list[dict]:
    """Read every page, waiting and retrying when the API is busy or briefly down."""
    cfg = settings()
    retry = Retry(total=5, backoff_factor=0.5, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",))
    rows, page, pages = [], 1, 1
    with requests.Session() as session:
        session.mount("http://", HTTPAdapter(max_retries=retry))
        session.mount("https://", HTTPAdapter(max_retries=retry))
        session.headers["X-API-Key"] = cfg.price_api_key
        while page <= pages:
            response = session.get(f"{cfg.price_api_url}/v1/prices", timeout=10,
                                   params={"from": start.isoformat(), "to": end.isoformat(), "page": page})
            response.raise_for_status()
            body = response.json()
            rows += body["data"]
            pages = body["total_pages"]
            page += 1
    return rows


def clean(fetched: pd.DataFrame, recent: pd.DataFrame) -> tuple[pd.DataFrame, list[tuple[str, str, dict]]]:
    """Split API rows into usable prices and rejects. `recent` holds earlier prices to compare against."""
    df = fetched.drop_duplicates(["model_code", "price_date"]).copy()  # pages can overlap
    df["raw_price"] = df.price
    # Plain floats, not a nullable type: there a comparison with a missing value gives <NA>, which silently drops rows.
    df["price"] = pd.to_numeric(df.price.astype("string").str.replace(",", ""), errors="coerce").astype("float64")
    df["price_date"] = pd.to_datetime(df.price_date)

    known = recent.assign(price=pd.to_numeric(recent.price), price_date=pd.to_datetime(recent.price_date), old=True)
    both = pd.concat([known, df.assign(old=False)], ignore_index=True).sort_values(["model_code", "price_date"])
    # The median of the previous week is not thrown off by a single wrong value.
    typical = both.groupby("model_code").price.transform(lambda p: p.shift().rolling(7, min_periods=1).median())
    both["jump"] = (both.price / typical - 1).abs()

    new = both[~both.old.astype(bool)]
    missing = new.price.isna() | (new.price <= 0)
    outlier = ~missing & (new.jump > MAX_JUMP)
    rejects = [
        (f"{r.model_code}|{r.price_date:%Y-%m-%d}", reason, {"price": r.raw_price, "currency": r.currency})
        for rows, reason in ((new[missing], "missing price"), (new[outlier], "price outlier"))
        for r in rows.itertuples()
    ]
    good = new[~missing & ~outlier]
    if len(good) + len(rejects) != len(df):
        raise RuntimeError(f"{len(df)} prices read, but {len(good)} accepted and {len(rejects)} rejected")
    return good[["model_code", "price_date", "price", "currency"]].astype({"price": "int64"}), rejects
