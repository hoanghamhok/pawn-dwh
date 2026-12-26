"""Fixtures shared by the tests. Those that need PostgreSQL use the server that the DWH_* variables point at."""

from __future__ import annotations

import os
import threading
import time
import uuid

import psycopg
import pytest
import uvicorn
from psycopg.conninfo import make_conninfo

from pipeline.config import settings


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    """An empty source database and warehouse of our own, so tests never touch real data and can run in parallel."""
    server = make_conninfo(settings().dwh_dsn, dbname="postgres")
    try:
        admin = psycopg.connect(server, autocommit=True, connect_timeout=5)
    except psycopg.OperationalError as error:
        if os.environ.get("CI"):
            raise
        pytest.skip(f"needs a PostgreSQL server: {error}")

    suffix = uuid.uuid4().hex[:8]
    oltp, dwh = f"test_oltp_{suffix}", f"test_dwh_{suffix}"
    folder = tmp_path_factory.mktemp("files")
    with pytest.MonkeyPatch.context() as env, admin:
        env.setenv("OLTP_DSN", make_conninfo(settings().dwh_dsn, dbname=oltp))
        env.setenv("DWH_DB", dwh)
        env.setenv("LAKE_URI", str(folder / "lake"))
        env.setenv("EVENT_TRANSPORT", "file")
        env.setenv("EVENTS_DIR", str(folder / "events"))
        env.setenv("DBT_TARGET_PATH", str(folder / "dbt"))
        env.setenv("DBT_LOG_PATH", str(folder / "dbt"))
        env.setenv("SIM_SCALE", "0.05")
        env.setenv("SIM_SEED", "26")  # a company where test_warehouse finds every situation it needs
        env.delenv("ALERT_WEBHOOK_URL", raising=False)
        try:
            for name in (oltp, dwh):
                admin.execute(f"create database {name}")
            from pipeline.__main__ import init

            init()
            yield
        finally:
            for name in (oltp, dwh):
                admin.execute(f"drop database if exists {name} with (force)")


@pytest.fixture
def dwh(warehouse):
    from pipeline.db import connect

    with connect(settings().dwh_dsn, autocommit=True) as conn:
        yield conn


@pytest.fixture(scope="module")
def price_provider():
    """The fake price API on a free port."""
    from simulator import price_api

    server = uvicorn.Server(uvicorn.Config(price_api.app, port=0, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.02)
    port = server.servers[0].sockets[0].getsockname()[1]
    with pytest.MonkeyPatch.context() as env:
        env.setenv("PRICE_API_URL", f"http://127.0.0.1:{port}")
        yield
    server.should_exit = True
    thread.join(timeout=5)


@pytest.fixture(params=["folder", "s3"])
def lake(request, tmp_path, monkeypatch):
    """The data lake, once in a local folder and once in an S3 bucket served by a fake S3 on this machine."""
    if request.param == "folder":
        monkeypatch.setenv("LAKE_URI", str(tmp_path))
        yield
        return
    import boto3
    from moto.server import ThreadedMotoServer

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    boto3.client("s3", endpoint_url=f"http://{host}:{port}", region_name="us-east-1").create_bucket(Bucket="lending")
    monkeypatch.setenv("LAKE_URI", f"s3://lending/bronze?scheme=http&endpoint_override={host}:{port}&region=us-east-1")
    yield
    server.stop()
