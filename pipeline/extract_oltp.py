"""Incremental extract of the core lending database into raw."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import psycopg
from psycopg import sql

from pipeline import ops
from pipeline.config import TIMEZONE, settings
from pipeline.db import connect

TABLES = ("branches", "products", "customers", "contracts", "installments", "payments")


def extract(day: date, tables: tuple[str, ...] = TABLES) -> None:
    for table in tables:
        with ops.step(f"extract_{table}", day) as result:
            result.read, result.written, result.message = _extract_table(table, day)


def _extract_table(table: str, day: date) -> tuple[int, int, str]:
    """Copy the rows that changed up to the end of `day`.

    The window normally covers one day. It starts earlier when previous days were missed, and covers everything on
    the first run. Because raw is keyed on (primary key, updated_at), running a window again adds nothing.
    """
    cfg = settings()
    day_start = datetime.combine(day, time.min, ZoneInfo(TIMEZONE))
    day_end = day_start + timedelta(days=1)
    source_name = f"oltp.{table}"

    with connect(cfg.oltp_dsn) as src, connect(cfg.dwh_dsn) as dwh:
        columns = _shared_columns(src, dwh, table, day)
        watermark = dwh.execute("select loaded_until from ops.watermarks where source = %s", (source_name,)).fetchone()
        since = min(watermark[0], day_start) if watermark else datetime(1900, 1, 1, tzinfo=ZoneInfo("UTC"))

        cols = sql.SQL(", ").join(map(sql.Identifier, columns))
        dwh.execute(sql.SQL("create temp table _extract as select {} from {} with no data").format(
            cols, sql.Identifier("raw", table)))
        # Stream straight from one server to the other: memory use does not grow with the table.
        unload = sql.SQL("copy (select {} from {} where updated_at >= %s and updated_at < %s) to stdout").format(
            cols, sql.Identifier(table))
        with src.cursor().copy(unload, (since, day_end)) as out, dwh.cursor() as cur:
            with cur.copy(sql.SQL("copy _extract ({}) from stdin").format(cols)) as into:
                for block in out:
                    into.write(block)
            read = cur.rowcount
        written = dwh.execute(
            sql.SQL("insert into {} ({}, _batch_date) select {}, %s from _extract on conflict do nothing").format(
                sql.Identifier("raw", table), cols, cols),
            (day,),
        ).rowcount
        # Same transaction as the load: the watermark can never run ahead of the data.
        dwh.execute(
            "insert into ops.watermarks (source, loaded_until) values (%s, %s) on conflict (source) do update"
            " set loaded_until = greatest(watermarks.loaded_until, excluded.loaded_until), updated_at = now()",
            (source_name, day_end),
        )
        # Without fresh statistics PostgreSQL may pick a very slow plan for the models that read this table next.
        dwh.execute(sql.SQL("analyze {}").format(sql.Identifier("raw", table)))
    return read, written, f"window from {since:%Y-%m-%d %H:%M}"


def _shared_columns(src: psycopg.Connection, dwh: psycopg.Connection, table: str, day: date) -> list[str]:
    """The columns to copy. A new source column raises an alert; a vanished one stops the load."""
    query = ("select column_name from information_schema.columns where table_schema = %s and table_name = %s"
             " order by ordinal_position")
    source = [r[0] for r in src.execute(query, ("public", table))]
    wanted = [r[0] for r in dwh.execute(query, ("raw", table)) if not r[0].startswith("_")]
    if missing := set(wanted) - set(source):
        raise RuntimeError(f"schema drift: {table} no longer has {sorted(missing)}")
    if added := set(source) - set(wanted):
        ops.alert("warn", f"extract_{table}", f"schema drift: new source columns {sorted(added)} are not loaded", day)
    return wanted
