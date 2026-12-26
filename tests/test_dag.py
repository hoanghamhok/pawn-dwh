"""The Airflow DAG: does it load, in the right order, and for the right day? Needs Airflow, which CI installs."""

import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")  # not just "airflow", which would also find the airflow folder of this repository

import pendulum
from airflow.serialization.serialized_objects import DagSerialization
from airflow.timetables.base import TimeRestriction

FILE = Path(__file__).parents[1] / "airflow" / "dags" / "lending_daily.py"
VIETNAM = pendulum.timezone("Asia/Ho_Chi_Minh")


@pytest.fixture(scope="module")
def module():
    spec = importlib.util.spec_from_file_location("lending_daily", FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def upstream(dag, task_id: str) -> set[str]:
    return {t.task_id for t in dag.get_task(task_id).get_flat_relatives(upstream=True)}


def test_nothing_is_modelled_before_everything_is_loaded_and_checked(module):
    assert upstream(module.dag, "dbt") == {
        "simulate_source_systems", "ingest.extract", "ingest.prices", "ingest.events", "ingest.lake",
        "ingest.sessions", "check_raw"}
    assert upstream(module.dag, "ingest.sessions") >= {"ingest.lake", "ingest.events"}
    assert "check_marts" in upstream(module.dag, "brief")


def test_the_run_at_one_in_the_morning_processes_the_day_before(module):
    scheduled = DagSerialization.from_dict(DagSerialization.to_dict(module.dag))  # what the scheduler works with
    period = TimeRestriction(scheduled.start_date, scheduled.end_date, catchup=True)
    first = scheduled.timetable.next_dagrun_info(last_automated_data_interval=None, restriction=period)
    second = scheduled.timetable.next_dagrun_info(last_automated_data_interval=first.data_interval, restriction=period)

    assert first.run_after == pendulum.datetime(2026, 12, 2, 1, tz=VIETNAM)
    assert business_date(module, first) == "2026-12-01"
    assert business_date(module, second) == "2026-12-02"


def business_date(module, run) -> str:
    command = module.dag.get_task("ingest.extract").bash_command
    start = pendulum.instance(run.data_interval.start).in_timezone("UTC")  # Airflow hands it over in UTC
    return module.dag.get_template_env().from_string(command).render(data_interval_start=start).split()[-1]


def test_a_failed_task_ends_up_in_the_alerts_of_the_pipeline(module, monkeypatch):
    commands = []
    monkeypatch.setattr(module.subprocess, "run", lambda command, **_: commands.append(command))

    class Task:
        task_id = "ingest.prices"

    module.raise_alert({"data_interval_start": pendulum.datetime(2026, 12, 1, 18, tz="UTC"), "task_instance": Task(),
                        "exception": RuntimeError("the price API is down")})

    assert commands[0][1:4] == ["-m", "pipeline", "alert"]
    assert "ingest.prices failed for 2026-12-02: the price API is down" in commands[0]
