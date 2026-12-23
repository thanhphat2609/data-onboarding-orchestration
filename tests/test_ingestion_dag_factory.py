"""One DAG per job file: the contract with data-onboarding-ingestion's files (ADR-0002)."""

from __future__ import annotations

import shutil
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import FIXTURES


def test_every_fixture_job_becomes_a_dag(factory: Any) -> None:
    dags = {name for name in vars(factory) if name.startswith("ingest__")}
    assert dags == {
        "ingest__crm-customers-daily",
        "ingest__sales-orders-daily",
        "ingest__shop-api-orders-daily",
        "ingest__shop-customers-by-segment-daily",
    }
    assert factory.INVALID_FILES == {}


def test_dag_settings_come_from_the_job(factory: Any) -> None:
    dag = getattr(factory, "ingest__shop-api-orders-daily")
    assert dag.kwargs["schedule"] == "0 3 * * *"
    assert dag.kwargs["max_active_runs"] == 1
    assert dag.kwargs["catchup"] is False
    assert dag.kwargs["default_args"]["pool"] == "conn__shop-api-nonprod"
    assert {"ingestion", "connection:shop-api-nonprod", "source:rest_api"} <= set(dag.kwargs["tags"])


def test_only_api_jobs_get_a_fetch_task(factory: Any) -> None:
    assert getattr(factory, "ingest__shop-api-orders-daily").tasks == [
        "validate",
        "fetch",
        "submit",
        "wait",
        "verify",
        "publish",
    ]
    assert getattr(factory, "ingest__sales-orders-daily").tasks == ["validate", "submit", "wait", "verify", "publish"]


def test_an_invalid_file_is_skipped_and_the_others_load(jobs_module: Any, tmp_path: Path, monkeypatch: Any) -> None:
    jobs = tmp_path / "jobs"
    shutil.copytree(FIXTURES / "jobs", jobs)
    (jobs / "broken.yaml").write_text("kind: IngestionJob\nname: broken\n", encoding="utf-8")
    (jobs / "wrong-name.yaml").write_text(
        (FIXTURES / "jobs" / "sales-orders-daily.yaml").read_text(encoding="utf-8"), encoding="utf-8"
    )
    monkeypatch.setattr(jobs_module, "JOBS_DIR", jobs)

    valid, invalid = jobs_module.load_jobs()

    assert len(valid) == 4
    assert set(invalid) == {"broken.yaml", "wrong-name.yaml"}
    assert "does not match" in invalid["wrong-name.yaml"]


def test_only_publish_emits_the_asset_and_only_publish_is_retried(factory: Any) -> None:
    tasks = getattr(factory, "ingest__sales-orders-daily").task_kwargs
    assert [name for name, kwargs in tasks.items() if "outlets" in kwargs] == ["publish"]
    assert [name for name, kwargs in tasks.items() if "retries" in kwargs] == ["publish"]


class FakeFlink:
    """Records the calls of ``flink_request`` and answers like the JobManager: a jar list, a run, then job answers."""

    def __init__(self, *jobs: dict[str, Any], config: dict[str, str] | None = None) -> None:
        self.calls: list[tuple[str, str, dict[str, Any]]] = []
        self.jobs = list(jobs)
        self.config = config or {}

    def __call__(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append((method, path, kwargs))
        if path == "/jars":
            return {"files": [{"name": "flink-python.jar", "id": "abc_flink-python.jar"}]}
        if path.endswith("/run"):
            return {"jobid": "job-1"}
        if path.endswith("/config"):
            return {"execution-config": {"user-config": self.config}}
        if path.startswith("/jobs/") and method == "GET":
            return self.jobs.pop(0)
        return {}


def vertex(name: str, read: int, complete: bool = True) -> dict[str, Any]:
    return {"name": name, "metrics": {"read-records": read, "read-records-complete": complete}}


def test_load_and_publish_start_the_runner_with_the_same_run(flink_module: Any, monkeypatch: Any) -> None:
    fake = FakeFlink()
    monkeypatch.setattr(flink_module, "flink_request", fake)
    run_id = flink_module.attempt_id("manual__2026-11-06T08:00:00+00:00", 2)
    assert run_id == "manual__2026-11-06T08_00_00_00_00-try2"

    assert flink_module.submit_load("shop-orders-daily.yaml", run_id, "2026-11-06", 2) == "job-1"
    flink_module.submit_publish("shop-orders-daily.yaml", run_id, "2026-11-06", 42)

    load, publish = (kwargs["json"] for _, path, kwargs in fake.calls if path == "/jars/abc_flink-python.jar/run")
    assert load["entryClass"] == flink_module.PYTHON_DRIVER
    assert (load["parallelism"], publish["parallelism"]) == (2, 1)
    common = [
        *("-py", flink_module.RUNNER_MAIN),
        *("--job", f"{flink_module.FLINK_PIPELINES_DIR}/jobs/shop-orders-daily.yaml"),
        *("--run-id", run_id, "--ingest-date", "2026-11-06"),
    ]
    assert load["programArgsList"] == [*common, "--no-wait"]
    assert publish["programArgsList"] == [*common, "--publish-rows", "42"]


def test_row_counts_come_from_the_flink_job(flink_module: Any, monkeypatch: Any) -> None:
    job = {"vertices": [vertex("Source: src[1]", 0), vertex("Calc[2]", 7), vertex("Sink: Filesystem", 7)]}
    monkeypatch.setattr(flink_module, "flink_request", FakeFlink(job, job, config={"expected_rows": "8"}))
    assert flink_module.row_counts("job-1") == (8, 7)

    monkeypatch.setattr(flink_module, "flink_request", FakeFlink(job))
    assert flink_module.row_counts("job-1") == (None, 7)


@pytest.mark.parametrize(
    ("vertices", "message"),
    [
        ([vertex("Source: src[1] -> Calc[2] -> Sink: Filesystem", 0)], "chaining"),
        ([vertex("Source: src[1]", 0), vertex("Sink: Filesystem", 7, complete=False)], "no complete"),
        ([vertex("Source: src[1]", 0)], "no complete"),
    ],
)
def test_a_count_flink_cannot_vouch_for_is_an_error(
    flink_module: Any, monkeypatch: Any, vertices: list[dict[str, Any]], message: str
) -> None:
    monkeypatch.setattr(flink_module, "flink_request", FakeFlink({"vertices": vertices}))
    with pytest.raises(RuntimeError, match=message):
        flink_module.row_counts("job-1")


def test_wait_returns_when_the_job_finishes_and_fails_otherwise(flink_module: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr(flink_module.time, "sleep", lambda _: None)
    monkeypatch.setattr(flink_module, "flink_request", FakeFlink({"state": "RUNNING"}, {"state": "FINISHED"}))
    flink_module.wait_for_job("job-1", timedelta(hours=1))

    monkeypatch.setattr(flink_module, "flink_request", FakeFlink({"state": "RUNNING"}, {"state": "FAILED"}))
    with pytest.raises(RuntimeError, match="ended in state FAILED"):
        flink_module.wait_for_job("job-1", timedelta(hours=1))


def test_wait_cancels_the_job_after_the_timeout(flink_module: Any, monkeypatch: Any) -> None:
    fake = FakeFlink({"state": "RUNNING"})
    monkeypatch.setattr(flink_module, "flink_request", fake)
    with pytest.raises(TimeoutError, match="cancelled"):
        flink_module.wait_for_job("job-1", timedelta(seconds=-1))
    assert ("PATCH", "/jobs/job-1?mode=cancel") in [(m, p) for m, p, _ in fake.calls]
