"""Daily load of the lending warehouse.

Each task calls the command line that people also use by hand (`python -m pipeline <step> --date <day>`), in the
pipeline's own virtual environment. Airflow only decides when and in which order things run, so a failed step can be
repeated from a terminal in exactly the same way.
"""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, CronDataIntervalTimetable, TaskGroup

HOME = os.environ.get("PIPELINE_HOME", "/opt/pawn-dwh")
PYTHON = os.environ.get("PIPELINE_PYTHON", "/opt/venv/bin/python")
VIETNAM = pendulum.timezone("Asia/Ho_Chi_Minh")

# The run at 01:00 processes the day before, which is the day its data interval starts on. {{ ds }} cannot be used:
# it is in UTC, where 01:00 in Vietnam is still the previous evening.
BUSINESS_DATE = "{{ data_interval_start.in_timezone('Asia/Ho_Chi_Minh').strftime('%Y-%m-%d') }}"


def raise_alert(context) -> None:
    """Called once a task has used up its retries."""
    day = context["data_interval_start"].in_timezone(VIETNAM).strftime("%Y-%m-%d")
    message = f"{context['task_instance'].task_id} failed for {day}: {context.get('exception')}"
    subprocess.run([PYTHON, "-m", "pipeline", "alert", "--source", "airflow", "--message", message, "--date", day],
                   cwd=HOME, check=False, timeout=60)


def step(name: str, *, minutes: int = 10, **kwargs) -> BashOperator:
    return BashOperator(
        task_id=name.replace("-", "_"),
        bash_command=f"{PYTHON} -m pipeline {name} --date {BUSINESS_DATE}",
        cwd=HOME,
        execution_timeout=timedelta(minutes=minutes),
        **kwargs,
    )


with DAG(
    dag_id="lending_daily",
    description="Core lending database, price API and app events into the warehouse",
    doc_md=__doc__,
    schedule=CronDataIntervalTimetable("0 1 * * *", timezone=VIETNAM),
    start_date=pendulum.datetime(2026, 12, 1, 1, tz=VIETNAM),
    end_date=pendulum.datetime(2027, 6, 30, 1, tz=VIETNAM),  # the simulated business ends here
    catchup=True,  # process every missed day, oldest first
    max_active_runs=1,  # days build on each other, so never two at once
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "on_failure_callback": raise_alert,
    },
    tags=["lending", "warehouse"],
) as dag:
    simulate = BashOperator(
        task_id="simulate_source_systems",
        doc_md="Demo only: lets the fake source systems live through the day. A real company has real ones.",
        bash_command=f"{PYTHON} -m simulator day --date {BUSINESS_DATE}",
        cwd=HOME,
        depends_on_past=True,
        execution_timeout=timedelta(minutes=10),
    )

    with TaskGroup("ingest") as ingest:
        extract = step("extract")
        prices = step("prices")
        events = step("events")
        events >> step("lake") >> step("sessions")

    (
        simulate
        >> ingest
        >> step("check-raw", doc_md="Stops the run when the warehouse did not receive everything the sources have.")
        >> step("dbt", minutes=30)
        >> step("check-marts", doc_md="Stops the run when the reports and the source disagree on an amount.")
        >> step("brief", retries=0)
    )
