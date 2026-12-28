"""Tests against a real Airflow. The other tests replace it with stubs."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag
from airflow.plugins_manager import get_plugin_info
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG
from airflow.serialization.serialized_objects import DagSerialization

from dagfoundry_plugins.operators.docker import DagFoundryDockerOperator
from dagfoundry_plugins.timetables import NSETimetable, NYSETimetable
from dagfoundry_plugins.tracking import (
    TRACKING_DB_URL_ENV,
    TRACKING_IMAGE_ENV,
    TRACKING_RUNTIME_JSON_ENV,
    RunState,
    SqlRunStateStore,
)

MANIFEST = "datasets/" + "a" * 64 + "/manifest.json"
RUNTIME = {"image": "dagfoundry-container:dev", "environment": "ci", "release": "r1"}


def test_airflow_finds_the_plugin() -> None:
    plugins = {plugin["name"]: plugin for plugin in get_plugin_info()}
    plugin = plugins["dagfoundry_shared"]
    assert "NYSETimetable" in str(plugin["timetables"])
    assert "NSETimetable" in str(plugin["timetables"])
    assert "PipelineRunListener" in str(plugin["listeners"])


@pytest.mark.parametrize("timetable_type", [NYSETimetable, NSETimetable])
def test_a_timetable_survives_dag_serialization(timetable_type: type[Any]) -> None:
    timetable = timetable_type(delay_minutes=15, extra_holidays=["2026-07-06"])
    dag = DAG("exchange", schedule=timetable, start_date=datetime(2026, 1, 1, tzinfo=UTC))
    # Airflow stores the serialized DAG as JSON.
    stored = json.loads(json.dumps(DagSerialization.to_dict(dag)))
    loaded = DagSerialization.from_dict(stored).timetable
    assert type(loaded) is timetable_type
    assert loaded.serialize() == timetable.serialize()


def test_the_operator_runs_on_the_real_docker_operator(monkeypatch: pytest.MonkeyPatch) -> None:
    requests: list[dict[str, Any]] = []

    def run_container(self: Any, _context: Any) -> str:
        request = json.loads(self.environment["DAGFOUNDRY_REQUEST"])
        requests.append(request)
        result = {
            "protocol": 1,
            "operation": request["operation"],
            "attempt_id": request["context"]["attempt_id"],
            "outputs": {"records": {"store": "staging", "manifest": MANIFEST}},
            "metrics": {},
        }
        return "DF_RESULT " + json.dumps(result)

    monkeypatch.setattr(DockerOperator, "execute", run_container)
    operator = DagFoundryDockerOperator(
        task_id="extract",
        runtime=RUNTIME,
        operation="database.extract@1",
        arguments={"table": "customers"},
    )
    assert operator.image == "dagfoundry-container:dev"
    assert operator.execute({"run_id": "run-1"}) == {
        "records": {"store": "staging", "manifest": MANIFEST}
    }
    assert requests[0]["arguments"] == {"table": "customers"}


def test_a_tracked_dag_records_every_mapped_task(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    url = f"sqlite:///{tmp_path / 'tracking.db'}"
    monkeypatch.delenv(TRACKING_IMAGE_ENV, raising=False)
    monkeypatch.delenv(TRACKING_RUNTIME_JSON_ENV, raising=False)
    monkeypatch.setenv(TRACKING_DB_URL_ENV, url)
    bag = DagBag(Path(__file__).parent / "dags")
    assert bag.import_errors == {}
    bag.dags["tracked"].test()

    store = SqlRunStateStore(url)
    (run,) = store.list_pipeline_runs(dag_id="tracked")
    assert run.state is RunState.SUCCESS
    attempts = store.list_task_attempts(run.pipeline_run_id)
    assert sorted((attempt.map_index, attempt.state) for attempt in attempts) == [
        (0, RunState.SUCCESS),
        (1, RunState.SUCCESS),
        (2, RunState.SUCCESS),
    ]
