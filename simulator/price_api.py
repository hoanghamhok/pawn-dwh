"""Market price API of an outside provider, with the usual flaws: rate limits, outages and dirty data.

Run it with: uvicorn simulator.price_api:app --port 8001
"""

from __future__ import annotations

import math
import zlib
from datetime import date

import pandas as pd
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse

from pipeline.config import settings
from simulator import world

app = FastAPI(title="Asset market prices")
_already_failed: set[tuple] = set()


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/v1/prices")
def get_prices(
    from_date: date = Query(alias="from"),
    to_date: date = Query(alias="to"),
    page: int = Query(1, ge=1),
    page_size: int = Query(200, ge=1, le=1000),
    x_api_key: str = Header(""),
):
    cfg = settings()
    if x_api_key != cfg.price_api_key:
        raise HTTPException(401, "invalid API key")

    # Some requests fail the first time and succeed when repeated.
    request = (from_date, to_date, page, page_size)
    luck = _chance("request", *request)
    if luck < 0.15 and request not in _already_failed:
        _already_failed.add(request)
        if luck < 0.08:
            return JSONResponse({"error": "too many requests"}, 429, headers={"Retry-After": "1"})
        return JSONResponse({"error": "temporarily unavailable"}, 503)

    table = world.prices(cfg.sim_seed).loc[pd.Timestamp(from_date):pd.Timestamp(to_date)]
    rows = [(day, model) for day in table.index for model in table.columns]
    first = (page - 1) * page_size
    # Pages overlap by one row, as happens when rows are inserted while a client is paging.
    chosen = rows[max(first - 1, 0) : first + page_size]
    data = [
        {
            "model_code": model,
            "price_date": f"{day:%Y-%m-%d}",
            "price": published(model, day.date(), int(table.at[day, model])),
            "currency": "VND",
        }
        for day, model in chosen
    ]
    return {"page": page, "total_pages": max(1, math.ceil(len(rows) / page_size)), "data": data}


def published(model: str, day: date, price: int) -> int | str | None:
    """What the provider publishes for a true price: sometimes missing, mistyped or formatted as text."""
    roll = _chance("price", model, day)
    if roll < 0.010:
        return None
    if roll < 0.012:
        return price * 10
    if roll < 0.060:
        return f"{price:,}"
    return price


def _chance(*parts) -> float:
    """A repeatable pseudo-random number in [0, 1) for these values."""
    return zlib.crc32("|".join(map(str, parts)).encode()) / 2**32
