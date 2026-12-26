"""The Databricks job, on Delta Lake and Spark Connect here. Auto Loader exists only on Databricks."""

import json
import os
import shutil
import socket
import subprocess
import sys
import uuid

import pytest
import yaml
from pyspark.sql import SparkSession

from lakehouse import steps
from pipeline.config import ROOT

SCHEMA = "spark_catalog.lending"
JARS = ROOT / "data" / "jars" / "delta"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    has_java = shutil.which("java") or os.environ.get("JAVA_HOME")
    if not os.environ.get("CI") and not (has_java and JARS.exists()):
        pytest.skip("needs Java and Delta Lake (scripts/get_delta_jars.sh)")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    folder = tmp_path_factory.mktemp("spark")
    environment = {k: v for k, v in os.environ.items() if k != "PYTHONPATH"} | {"PYSPARK_PYTHON": sys.executable}
    server = subprocess.Popen(
        [sys.executable, ROOT / "tests" / "connect_server.py", str(port), folder.as_posix(), JARS.as_posix()],
        cwd=folder, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    before = dict(os.environ)
    try:
        assert any(line.strip() == "ready" for line in server.stdout), "Spark did not start"
        url = f"sc://127.0.0.1:{port}"
        session = SparkSession.builder.remote(url).getOrCreate()
        session.conf.set("test.url", url)
        session.conf.set("spark.sql.session.timeZone", steps.TIMEZONE)
        yield session
        session.stop()
    finally:
        os.environ.clear()  # the other Spark tests use Spark without Connect
        os.environ.update(before)
        server.stdin.close()
        server.wait(60)


@pytest.fixture
def run(spark, tmp_path):
    spark.sql(f"drop schema if exists {SCHEMA} cascade")
    spark.sql(f"create schema {SCHEMA}")

    def run(*only: str) -> None:
        for step in only or ("bronze", "silver", "gold", "check"):
            if step == "bronze":
                steps.bronze(spark, SCHEMA, tmp_path.as_posix(), source="text")
            else:
                getattr(steps, step)(spark, SCHEMA)

    return run


@pytest.fixture
def deliver(tmp_path):
    def deliver(day: str, *messages: bytes, name: str = "events") -> None:
        folder = tmp_path / "events" / f"dt={day}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{name}.jsonl").write_bytes(b"\n".join(messages) + b"\n")

    return deliver


def event(at: str, device: str = "a", kind: str = "app_open", **fields) -> bytes:
    return json.dumps({"event_id": str(uuid.uuid4()), "event_type": kind, "event_time": f"{at}+07:00",
                       "device_id": device, "platform": "ios"} | fields, ensure_ascii=False).encode()


def visits(spark) -> list[tuple]:
    rows = spark.sql(f"select * from {SCHEMA}.gold_visits order by device_id, started_at").collect()
    return [(r.device_id, str(r.session_date), r.event_count, r.duration_seconds) for r in rows]


def test_every_line_ends_up_as_one_event_or_as_a_reject_with_its_reason(spark, run, deliver):
    good = event("2026-12-01T09:00:00", kind="start_application", application_id="HĐ-1",
                 properties={"product_code": "CAR", "requested_amount": 5_000_000})
    deliver("2026-12-01", good, good, b'{"event_id": ', good.replace(b"CAR", b"\xff"), event("2026-12-05T09:00:00"))
    deliver("oops", event("2026-12-01T09:00:00"))
    run("bronze", "silver", "gold")

    [stored] = spark.table(f"{SCHEMA}.silver_events").collect()
    assert (stored.application_id, stored.product_code, stored.requested_amount) == ("HĐ-1", "CAR", 5_000_000)
    [at] = spark.sql(f"select date_format(event_time, 'yyyy-MM-dd HH:mm') from {SCHEMA}.silver_events").first()
    assert at == "2026-12-01 09:00"
    reasons = [r.reason for r in spark.table(f"{SCHEMA}.silver_rejects").orderBy("reason").collect()]
    assert reasons == ["event_time in the future", "folder without a date", "invalid JSON", "invalid JSON"]
    with pytest.raises(RuntimeError, match="unusable"):  # 4 of 6 lines is far too many
        run("check")


def test_running_again_changes_nothing(spark, run, deliver):
    deliver("2026-12-01", event("2026-12-01T09:00:00"), event("2026-12-01T09:10:00"), *[
        event("2026-12-01T10:00:00", device=f"d{n}") for n in range(60)], b"broken")
    run()
    before = {t: sorted(map(str, spark.table(f"{SCHEMA}.{t}").collect()))
              for t in ("bronze_events", "silver_events", "silver_rejects", "gold_visits", "gold_app_funnel")}
    run()
    assert before == {t: sorted(map(str, spark.table(f"{SCHEMA}.{t}").collect())) for t in before}
    assert len(before["silver_rejects"]) == 1


def test_a_late_event_extends_a_visit_or_turns_two_into_one(spark, run, deliver):
    deliver("2026-12-01", event("2026-12-01T23:50:00"), event("2026-12-01T09:00:00", device="b"),
            event("2026-12-01T09:50:00", device="b"))
    run()
    assert len(visits(spark)) == 3
    deliver("2026-12-02", event("2026-12-02T00:10:00"), event("2026-12-01T09:25:00", device="b"))
    run()
    assert visits(spark) == [("a", "2026-12-01", 2, 1200), ("b", "2026-12-01", 3, 3000)]


def test_nothing_is_left_out_after_a_step_failed(spark, run, deliver):
    deliver("2026-12-01", event("2026-12-01T09:00:00"))
    run()
    deliver("2026-12-02", event("2026-12-02T09:00:00"))
    run("bronze")  # silver fails
    deliver("2026-12-03", event("2026-12-03T09:00:00"))
    run("bronze", "silver")  # gold fails
    deliver("2026-12-02", event("2026-12-02T15:00:00"), name="late")  # a file for a day that is already done
    run()
    assert [v[1] for v in visits(spark)] == ["2026-12-01", "2026-12-02", "2026-12-02", "2026-12-03"]


def test_the_tasks_of_the_job_run_as_databricks_starts_them(spark, run, deliver, tmp_path):
    deliver("2026-12-01", event("2026-12-01T09:00:00"), event("2026-12-01T09:10:00"))
    run("bronze")  # Auto Loader, which that task uses, is not available here
    job = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))["resources"]["jobs"]["clickstream"]
    values = {"${workspace.file_path}": str(ROOT), "${var.catalog}.lending": SCHEMA}
    for task in job["tasks"][1:]:
        script = task["spark_python_task"]
        arguments = [values.get(p, p) for p in script["parameters"]]
        done = subprocess.run(
            [sys.executable, "-W", "ignore", ROOT / script["python_file"], *arguments], cwd=tmp_path,
            env=os.environ | {"SPARK_REMOTE": spark.conf.get("test.url")}, capture_output=True, text=True)
        assert done.returncode == 0, done.stderr
    assert visits(spark) == [("a", "2026-12-01", 2, 600)]
