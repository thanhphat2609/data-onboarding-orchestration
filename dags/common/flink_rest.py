"""The Flink JobManager's REST API: the only thing an ingestion DAG talks to (ingestion ADR-0010, ADR-0020).

Reading the source, counting it, writing the lake and publishing are the work of data-onboarding-ingestion's runner,
which is mounted on the JobManager together with the merged ``pipelines/``. This module starts it (``submit_load``,
``submit_publish``: the flink-python jar's ``PythonDriver``), follows its job and reads the two row counts from it. No
Airflow import.
"""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import requests

log = logging.getLogger(__name__)

FLINK_REST_URL = os.environ.get("FLINK_REST_URL", "http://flink-jobmanager:8081")
FLINK_TERMINAL_STATES = {"FINISHED", "FAILED", "CANCELED"}
# flink-python's PythonDriver runs main.py on the JobManager. The jar is copied to the shared volume by the ingestion
# stack; the runner and the merged pipelines/ are mounted on the JobManager.
PYTHON_JAR = Path(os.environ.get("FLINK_PYTHON_JAR", "/opt/flink-examples/flink-python.jar"))
PYTHON_DRIVER = "org.apache.flink.client.python.PythonDriver"
RUNNER_MAIN = os.environ.get("FLINK_RUNNER_MAIN", "/opt/runner/main.py")
FLINK_PIPELINES_DIR = os.environ.get("FLINK_PIPELINES_DIR", "/opt/ingestion/pipelines")
# The runner counts the source before it answers and gives up after 600 s (COUNT_TIMEOUT_S in its jdbc_meta.py).
SUBMIT_TIMEOUT_S = 900


def flink_request(method: str, path: str, timeout: int = 30, **kwargs: Any) -> dict[str, Any]:
    """One call to the Flink JobManager's REST API; the JSON answer, or an empty dict."""
    response = requests.request(method, f"{FLINK_REST_URL}{path}", timeout=timeout, **kwargs)
    if not response.ok:
        # Flink's answer says why (for example the Python error of a runner that failed to start); keep it.
        raise RuntimeError(f"Flink {method} {path}: {response.status_code} {response.text[:1500]}")
    return response.json() if response.content else {}


def attempt_id(run_id: str, attempt: int) -> str:
    """The runner's run id: the DAG run and the try of ``submit``, so a repeated task never reuses a staging folder."""
    return f"{re.sub(r'[^A-Za-z0-9_.-]', '_', run_id)}-try{attempt}"


def upload_jar(jar: Path) -> str:
    """Uploads the JAR once and reuses it by file name, so repeated runs do not pile up copies."""
    for uploaded in flink_request("GET", "/jars").get("files", []):
        if uploaded["name"] == jar.name:
            return uploaded["id"]
    with jar.open("rb") as content:
        result = flink_request(
            "POST", "/jars/upload", files={"jarfile": (jar.name, content, "application/x-java-archive")}
        )
    return result["filename"].rsplit("/", 1)[-1]


def _start_runner(job_file: str, run_id: str, ingest_date: str, options: list[str], parallelism: int) -> str:
    """Runs the runner on the JobManager until it has submitted its Flink job; returns that job's id."""
    arguments = ["-py", RUNNER_MAIN, "--job", f"{FLINK_PIPELINES_DIR}/jobs/{job_file}"]
    arguments += ["--run-id", run_id, "--ingest-date", ingest_date, *options]
    body = {"entryClass": PYTHON_DRIVER, "programArgsList": arguments, "parallelism": parallelism}
    result = flink_request("POST", f"/jars/{upload_jar(PYTHON_JAR)}/run", timeout=SUBMIT_TIMEOUT_S, json=body)
    return str(result["jobid"])


def submit_load(job_file: str, run_id: str, ingest_date: str, parallelism: int) -> str:
    """Starts the Flink job that copies the source to the run's staging folder; ``wait_for_job`` follows it."""
    flink_job_id = _start_runner(job_file, run_id, ingest_date, ["--no-wait"], parallelism)
    log.info("Submitted Flink job %s (run %s, ingest_date %s)", flink_job_id, run_id, ingest_date)
    return flink_job_id


def submit_publish(job_file: str, run_id: str, ingest_date: str, rows: int) -> None:
    """Moves the run's staged partition to the table path. Done when this returns; safe to repeat."""
    _start_runner(job_file, run_id, ingest_date, ["--publish-rows", str(rows)], 1)


def wait_for_job(flink_job_id: str, timeout: timedelta) -> None:
    """Polls the JobManager until the job ends; cancels it after ``timeout`` (deferrable in Phase 5)."""
    deadline = time.monotonic() + timeout.total_seconds()
    while True:
        state = flink_request("GET", f"/jobs/{flink_job_id}")["state"]
        if state in FLINK_TERMINAL_STATES:
            break
        if time.monotonic() > deadline:
            flink_request("PATCH", f"/jobs/{flink_job_id}?mode=cancel")
            raise TimeoutError(f"Flink job {flink_job_id} exceeded runtime.timeout {timeout}; cancelled")
        time.sleep(5)
    if state != "FINISHED":
        raise RuntimeError(f"Flink job {flink_job_id} ended in state {state}")
    log.info("Flink job %s finished", flink_job_id)


def row_counts(flink_job_id: str) -> tuple[int | None, int]:
    """(rows the source had, rows the sink received) of a finished load; the first is None when the job skips it."""
    settings = flink_request("GET", f"/jobs/{flink_job_id}/config")["execution-config"]["user-config"]
    expected = settings.get("expected_rows")
    sinks = [v for v in flink_request("GET", f"/jobs/{flink_job_id}")["vertices"] if "Sink:" in v["name"]]
    if len(sinks) != 1 or not sinks[0]["metrics"]["read-records-complete"]:
        raise RuntimeError(f"Flink job {flink_job_id} has no complete record count for its sink")
    if sinks[0]["name"].startswith("Source:"):
        # Source and sink in one task: Flink counts nothing and says 0 (ingestion ADR-0020).
        raise RuntimeError(f"Flink job {flink_job_id} ran with operator chaining on, so it counted no records")
    return (int(expected) if expected is not None else None), int(sinks[0]["metrics"]["read-records"])
