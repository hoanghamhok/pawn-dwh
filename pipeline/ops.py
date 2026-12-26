"""Run history, alerts and quarantine: how the pipeline reports on itself."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date

import pandas as pd
import psycopg
import requests

from pipeline.config import settings
from pipeline.db import connect, upsert_frame

log = logging.getLogger("pipeline")


@dataclass
class StepResult:
    read: int = 0
    written: int = 0
    rejected: int = 0
    message: str | None = None


@contextmanager
def step(name: str, day: date) -> Iterator[StepResult]:
    """Record a step in ops.pipeline_runs, whether it succeeds or fails.

    Uses its own connection, so the record survives when the step's transaction is rolled back.
    """
    result = StepResult()
    with connect(settings().dwh_dsn, autocommit=True) as conn:
        # A run that was killed could not report back. The same step never runs twice at once, so that one is over.
        conn.execute("update ops.pipeline_runs set status = 'failed', message = 'stopped without reporting back'"
                     " where step = %s and status = 'running'", (name,))
        run_id = conn.execute(
            "insert into ops.pipeline_runs (step, business_date, status) values (%s, %s, 'running') returning run_id",
            (name, day),
        ).fetchone()[0]
        try:
            yield result
        except Exception as error:
            _finish(conn, run_id, "failed", result, f"{type(error).__name__}: {error}"[:2000])
            raise  # whoever runs the step decides whether to retry or to raise an alert
        _finish(conn, run_id, "success", result, result.message)
    log.info("%-12s %s  read=%d written=%d rejected=%d %s", name, day, result.read, result.written, result.rejected,
             result.message or "")


def _finish(conn: psycopg.Connection, run_id: int, status: str, r: StepResult, message: str | None) -> None:
    conn.execute(
        "update ops.pipeline_runs set status = %s, finished_at = clock_timestamp(), rows_read = %s, rows_written = %s,"
        " rows_rejected = %s, message = %s where run_id = %s",
        (status, r.read, r.written, r.rejected, message, run_id),
    )


def alert(severity: str, source: str, message: str, day: date | None = None) -> None:
    """Store an alert, and post it to the webhook if there is one. Alerting must never break the pipeline."""
    log.warning("[%s] %s: %s", severity, source, message)
    cfg = settings()
    try:
        with connect(cfg.dwh_dsn) as conn:
            conn.execute("insert into ops.alerts (severity, source, business_date, message) values (%s, %s, %s, %s)",
                         (severity, source, day, message[:2000]))
        if cfg.alert_webhook_url:
            text = f"[{severity.upper()}] {source}: {message[:500]}"
            requests.post(cfg.alert_webhook_url, json={"text": text}, timeout=5).raise_for_status()
    except (psycopg.Error, requests.RequestException):
        log.exception("could not deliver the alert")


def quarantine(conn: psycopg.Connection, source: str, day: date, rejects: list[tuple[str, str, object]]) -> int:
    """Set aside (record_ref, reason, payload) rows that failed validation, so they can be inspected later."""
    frame = pd.DataFrame(
        [(source, ref, day, reason, _as_text(payload)) for ref, reason, payload in rejects],
        columns=["source", "record_ref", "business_date", "reason", "payload"],
    ).drop_duplicates(["source", "record_ref"])
    return upsert_frame(conn, frame, "ops.quarantine", ["source", "record_ref"], update=False)


def _as_text(payload: object) -> str:
    if isinstance(payload, bytes):  # a message, which can hold anything; PostgreSQL has no null character
        return payload.decode("utf-8", "replace").replace("\x00", "\ufffd")
    return json.dumps(payload, default=str)
