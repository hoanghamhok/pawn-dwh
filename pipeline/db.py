"""Small PostgreSQL helpers shared by the pipeline and the simulator."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import psycopg
from psycopg import sql

from pipeline.config import TIMEZONE


def connect(dsn: str, **kwargs) -> psycopg.Connection:
    """Open a connection whose session time zone is the business time zone, so `::date` means a local day."""
    return psycopg.connect(dsn, options=f"-c timezone={TIMEZONE}", **kwargs)


def run_script(conn: psycopg.Connection, path: Path) -> None:
    conn.execute(path.read_text(encoding="utf-8"))


def table_id(name: str) -> sql.Composable:
    return sql.Identifier(*name.split("."))


def query_frame(conn: psycopg.Connection, query: str, params=None) -> pd.DataFrame:
    cur = conn.execute(query, params)
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


def upsert_frame(conn: psycopg.Connection, df: pd.DataFrame, table: str, key: list[str], *, update: bool) -> int:
    """Bulk load a frame through a temporary table and merge it on `key`.

    With update=False existing rows are kept, which makes reloading the same data a no-op.
    Returns the number of rows inserted or updated.
    """
    if df.empty:
        return 0
    cols = sql.SQL(", ").join(map(sql.Identifier, df.columns))
    target = table_id(table)
    conn.execute("drop table if exists _load")
    conn.execute(sql.SQL("create temp table _load as select {} from {} with no data").format(cols, target))
    with conn.cursor().copy(sql.SQL("copy _load ({}) from stdin with (format csv)").format(cols)) as copy:
        copy.write(df.to_csv(index=False, header=False))
    changes = [c for c in df.columns if c not in key]
    action = sql.SQL("nothing")
    if update and changes:
        action = sql.SQL("update set {}").format(
            sql.SQL(", ").join(sql.SQL("{0} = excluded.{0}").format(sql.Identifier(c)) for c in changes)
        )
    merged = conn.execute(
        sql.SQL("insert into {} ({}) select {} from _load on conflict ({}) do {}").format(
            target, cols, cols, sql.SQL(", ").join(map(sql.Identifier, key)), action
        )
    )
    return merged.rowcount
