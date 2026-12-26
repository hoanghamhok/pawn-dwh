"""Settings, read from environment variables (and from .env when there is one)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
TIMEZONE = "Asia/Ho_Chi_Minh"
EVENT_TOPIC = "app-events"
DLQ_TOPIC = "app-events-dlq"

load_dotenv(ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    oltp_dsn: str
    dwh_dsn: str
    price_api_url: str
    price_api_key: str
    event_transport: str
    kafka_bootstrap: str
    lake_uri: str
    sim_seed: int
    sim_scale: float
    alert_webhook_url: str


def settings() -> Settings:
    """Read on every call, so tests and containers can change the environment."""
    env = os.environ
    host, port = env.get("DWH_HOST", "localhost"), env.get("DWH_PORT", "5433")
    user, password = env.get("DWH_USER", "pawn"), env.get("DWH_PASSWORD", "pawn")
    return Settings(
        oltp_dsn=env.get("OLTP_DSN", "postgresql://pawn:pawn@localhost:5433/oltp"),
        dwh_dsn=f"host={host} port={port} user={user} password={password} dbname={env.get('DWH_DB', 'dwh')}",
        price_api_url=env.get("PRICE_API_URL", "http://localhost:8001"),
        price_api_key=env.get("PRICE_API_KEY", "local-dev-key"),
        event_transport=env.get("EVENT_TRANSPORT", "kafka"),
        kafka_bootstrap=env.get("KAFKA_BOOTSTRAP", "localhost:9094"),
        lake_uri=env.get("LAKE_URI", "data/lake"),
        sim_seed=int(env.get("SIM_SEED", "88")),
        sim_scale=float(env.get("SIM_SCALE", "1.0")),
        alert_webhook_url=env.get("ALERT_WEBHOOK_URL", ""),
    )


def event_file(day) -> Path:
    """Where the simulator leaves a day's app events when EVENT_TRANSPORT=file."""
    return ROOT / os.environ.get("EVENTS_DIR", "data/events") / f"dt={day:%Y-%m-%d}" / "events.jsonl"
