"""Tests for pipeline run tracking models, SqlRunStateStore, PipelineRunListener, and @tracked_dag."""

from __future__ import annotations

import importlib
import json
import sys
import types
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from dagfoundry_plugins.protocol import ContainerProtocolError, ContainerRuntime
from dagfoundry_plugins.tracking import (
    TRACKING_DB_URL_ENV,
    TRACKING_IMAGE_ENV,
    TRACKING_OPERATION,
    ContainerRunStateStore,
    PipelineRunListener,
    PipelineRunRecord,
    RunState,
    SqlRunStateStore,
    TaskAttemptRecord,
    attach_run_tracking,
    make_pipeline_run_id,
    make_task_attempt_id,
    store_from_env,
    tracked_dag,
)
from dagfoundry_plugins.tracking.container_store import _default_docker_runner


def test_deterministic_unique_identifiers() -> None:
    id_a = make_pipeline_run_id("prod", "orders_etl", "scheduled__2026-07-02")
    id_b = make_pipeline_run_id("prod", "orders_etl", "scheduled__2026-07-02")
    id_dev = make_pipeline_run_id("dev", "orders_etl", "scheduled__2026-07-02")
    assert id_a == id_b
    assert id_a != id_dev

    t1 = make_task_attempt_id(id_a, "extract", -1, 1)
    t2 = make_task_attempt_id(id_a, "extract", -1, 2)
    assert t1 != t2


def test_sql_run_state_store_lifecycle_and_queries(tmp_path: Path) -> None:
    db_url = f"sqlite:///{tmp_path / 'tracking.db'}"
    store = SqlRunStateStore(db_url)
    run_id = make_pipeline_run_id("pilot", "customer_etl", "run-001")
    started = datetime(2026, 7, 2, 10, 0, tzinfo=UTC)
    finished = datetime(2026, 7, 2, 10, 5, tzinfo=UTC)

    store.upsert_pipeline_run(
        PipelineRunRecord(
            pipeline_run_id=run_id,
            environment="pilot",
            release="rel-001",
            dag_id="customer_etl",
            airflow_run_id="run-001",
            state=RunState.RUNNING,
            started_at=started,
        )
    )
    attempt_id = make_task_attempt_id(run_id, "extract", -1, 1)
    store.upsert_task_attempt(
        TaskAttemptRecord(
            attempt_id=attempt_id,
            pipeline_run_id=run_id,
            task_id="extract",
            operation="database.extract@1",
            state=RunState.RUNNING,
            started_at=started,
        )
    )
    store.upsert_task_attempt(
        TaskAttemptRecord(
            attempt_id=attempt_id,
            pipeline_run_id=run_id,
            task_id="extract",
            state=RunState.SUCCESS,
            finished_at=finished,
            outputs={"records": {"store": "staging", "manifest": "datasets/abc/manifest.json"}},
        )
    )
    store.upsert_pipeline_run(
        PipelineRunRecord(
            pipeline_run_id=run_id,
            environment="pilot",
            dag_id="customer_etl",
            airflow_run_id="run-001",
            state=RunState.SUCCESS,
            finished_at=finished,
        )
    )

    loaded = store.get_pipeline_run(run_id)
    assert loaded is not None
    assert loaded.state is RunState.SUCCESS
    assert loaded.release == "rel-001"
    assert loaded.started_at == started
    assert loaded.finished_at == finished

    assert len(store.list_pipeline_runs(dag_id="customer_etl", state=RunState.SUCCESS)) == 1
    assert store.list_pipeline_runs(dag_id="customer_etl", state=RunState.FAILED) == []

    (attempt,) = store.list_task_attempts(run_id)
    assert attempt.state is RunState.SUCCESS
    assert attempt.operation == "database.extract@1"
    assert attempt.started_at == started
    assert attempt.finished_at == finished
    assert attempt.outputs == {
        "records": {"store": "staging", "manifest": "datasets/abc/manifest.json"}
    }


def test_store_from_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(TRACKING_DB_URL_ENV, raising=False)
    assert store_from_env() is None

    monkeypatch.setenv(TRACKING_DB_URL_ENV, f"sqlite:///{tmp_path / 'env.db'}")
    store = store_from_env()
    assert store is not None


def test_pipeline_run_listener_tracks_success_and_failure(tmp_path: Path) -> None:
    store = SqlRunStateStore(f"sqlite:///{tmp_path / 'listener.db'}")
    listener = PipelineRunListener(store=store, environment="prod", release="v1.2.3")

    dag_run = SimpleNamespace(
        dag_id="nyse_trades",
        run_id="scheduled__2026-07-02",
        data_interval_start=datetime(2026, 7, 2, 0, 0, tzinfo=UTC),
        data_interval_end=datetime(2026, 7, 3, 0, 0, tzinfo=UTC),
    )
    ti = SimpleNamespace(
        dag_id="nyse_trades",
        run_id="scheduled__2026-07-02",
        task_id="load",
        map_index=-1,
        try_number=1,
        task=SimpleNamespace(operation="warehouse.load@1"),
    )

    listener.on_dag_run_running(dag_run)
    listener.on_task_instance_running(None, ti)
    listener.on_task_instance_failed(None, ti, error=RuntimeError("boom"))
    listener.on_dag_run_failed(dag_run, msg="task load failed")

    run_id = make_pipeline_run_id("prod", "nyse_trades", "scheduled__2026-07-02")
    run_record = store.get_pipeline_run(run_id)
    assert run_record is not None
    assert run_record.state is RunState.FAILED
    assert run_record.error_message == "task load failed"
    assert run_record.release == "v1.2.3"

    (attempt,) = store.list_task_attempts(run_id)
    assert attempt.state is RunState.FAILED
    assert attempt.operation == "warehouse.load@1"
    assert attempt.error_message == "boom"


def test_tracked_dag_decorator_chains_callbacks_and_tracks_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    class FakeTask:
        def __init__(self, task_id: str, operation: str) -> None:
            self.task_id = task_id
            self.operation = operation
            self.on_execute_callback: Any = None
            self.on_success_callback: Any = None
            self.on_failure_callback: Any = None

    class FakeDAG:
        def __init__(self, dag_id: str, **kwargs: Any) -> None:
            self.dag_id = dag_id
            self.on_success_callback = kwargs.get("on_success_callback")
            self.on_failure_callback = kwargs.get("on_failure_callback")
            self.tasks = [FakeTask("extract", "database.extract@1")]

    def fake_airflow_dag(**dag_kwargs: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        def decorate(func: Callable[..., Any]) -> Callable[..., Any]:
            def factory() -> FakeDAG:
                func()
                return FakeDAG(**dag_kwargs)

            return factory

        return decorate

    airflow_mod = types.ModuleType("airflow")
    sdk_mod = types.ModuleType("airflow.sdk")
    sdk_mod.dag = fake_airflow_dag  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_mod)

    store = SqlRunStateStore(f"sqlite:///{tmp_path / 'decorator.db'}")
    user_callback_called: list[str] = []

    @tracked_dag(
        dag_id="nse_orders",
        store=store,
        environment="prod",
        release="r42",
        on_success_callback=lambda ctx: user_callback_called.append(ctx["run_id"]),
    )
    def nse_orders() -> None:
        return None

    dag_obj = nse_orders()
    assert len(dag_obj.on_success_callback) == 2

    context = {
        "dag": dag_obj,
        "dag_run": SimpleNamespace(dag_id="nse_orders", run_id="manual__1"),
        "ti": SimpleNamespace(
            dag_id="nse_orders",
            run_id="manual__1",
            task_id="extract",
            map_index=-1,
            try_number=1,
            task=dag_obj.tasks[0],
        ),
        "run_id": "manual__1",
    }
    for cb in dag_obj.tasks[0].on_execute_callback:
        cb(context)
    for cb in dag_obj.tasks[0].on_success_callback:
        cb(context)
    for cb in dag_obj.on_success_callback:
        cb(context)

    assert user_callback_called == ["manual__1"]
    expected_id = make_pipeline_run_id("prod", "nse_orders", "manual__1")
    record = store.get_pipeline_run(expected_id)
    assert record is not None
    assert record.state is RunState.SUCCESS
    assert record.started_at is not None
    assert record.finished_at is not None
    (attempt,) = store.list_task_attempts(expected_id)
    assert attempt.state is RunState.SUCCESS
    assert attempt.operation == "database.extract@1"


def test_attach_run_tracking_works_directly_on_dag_object(tmp_path: Path) -> None:
    store = SqlRunStateStore(f"sqlite:///{tmp_path / 'attach.db'}")
    dag = SimpleNamespace(
        dag_id="direct_dag",
        on_success_callback=None,
        on_failure_callback=None,
        tasks=[],
    )
    attach_run_tracking(dag, store=store, environment="stage")
    for cb in dag.on_failure_callback:
        cb(
            {
                "dag": dag,
                "dag_run": SimpleNamespace(dag_id="direct_dag", run_id="run-9"),
                "exception": ValueError("bad data"),
            }
        )
    record = store.get_pipeline_run(make_pipeline_run_id("stage", "direct_dag", "run-9"))
    assert record is not None
    assert record.state is RunState.FAILED
    assert record.error_message == "bad data"


def _mapped_instance(map_index: int | None) -> SimpleNamespace:
    return SimpleNamespace(
        dag_id="mapped", run_id="run-1", task_id="square", map_index=map_index, try_number=1
    )


def test_listener_keeps_the_index_of_every_mapped_task(tmp_path: Path) -> None:
    store = SqlRunStateStore(f"sqlite:///{tmp_path / 'mapped.db'}")
    listener = PipelineRunListener(store=store, environment="prod")
    for map_index in (None, -1, 0, 1):
        listener.on_task_instance_running(None, _mapped_instance(map_index))

    attempts = store.list_task_attempts(make_pipeline_run_id("prod", "mapped", "run-1"))
    assert sorted(attempt.map_index for attempt in attempts) == [-1, 0, 1]


def test_callbacks_keep_the_index_of_every_mapped_task(tmp_path: Path) -> None:
    store = SqlRunStateStore(f"sqlite:///{tmp_path / 'mapped.db'}")
    task = SimpleNamespace(task_id="square")
    dag = SimpleNamespace(dag_id="mapped", tasks=[task])
    attach_run_tracking(dag, store=store, environment="prod")
    for map_index in (0, 1):
        for callback in task.on_execute_callback:
            callback({"dag": dag, "ti": _mapped_instance(map_index)})

    attempts = store.list_task_attempts(make_pipeline_run_id("prod", "mapped", "run-1"))
    assert sorted(attempt.map_index for attempt in attempts) == [0, 1]


def _run_with_mounts(monkeypatch: pytest.MonkeyPatch, *mounts: dict[str, Any]) -> list[str]:
    """Return the `--mount` values of the `docker run` command."""
    commands: list[list[str]] = []

    def fake_run(command: list[str], **_kwargs: Any) -> SimpleNamespace:
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout="DF_RESULT {}\n", stderr="")

    monkeypatch.setattr("dagfoundry_plugins.tracking.container_store.subprocess.run", fake_run)
    runtime = ContainerRuntime(
        image="dagfoundry-container:dev", environment="prod", release="rel-9", mounts=mounts
    )
    assert _default_docker_runner(runtime, "{}") == "DF_RESULT {}"
    (command,) = commands
    assert command[-2:] == ["dagfoundry-container:dev", "run"]
    return [command[index + 1] for index, part in enumerate(command) if part == "--mount"]


def test_docker_runner_passes_the_runtime_mounts(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _run_with_mounts(monkeypatch) == []
    assert _run_with_mounts(
        monkeypatch,
        {"Type": "volume", "Source": "tracking", "Target": "/data"},
        {"type": "bind", "source": "/etc/a,b", "target": "/config", "ReadOnly": True},
        {"Type": "tmpfs", "Source": None, "Target": "/scratch"},
    ) == [
        "type=volume,source=tracking,target=/data",
        'type=bind,"source=/etc/a,b",target=/config,readonly',
        "type=tmpfs,target=/scratch",
    ]


@pytest.mark.parametrize(
    ("mount", "message"),
    [
        ({"Type": "volume", "Source": "tracking"}, "needs a Target"),
        ({"Target": "/data", "VolumeOptions": {"NoCopy": True}}, "volumeoptions"),
    ],
)
def test_docker_runner_refuses_a_mount_it_cannot_pass_on(
    monkeypatch: pytest.MonkeyPatch, mount: dict[str, Any], message: str
) -> None:
    with pytest.raises(ContainerProtocolError, match=message):
        _run_with_mounts(monkeypatch, mount)


def test_plugin_registers_listener(monkeypatch: pytest.MonkeyPatch) -> None:
    airflow_mod = types.ModuleType("airflow")
    timetables_pkg = types.ModuleType("airflow.timetables")
    base_mod = types.ModuleType("airflow.timetables.base")
    base_mod.DataInterval = object  # type: ignore[attr-defined]
    base_mod.DagRunInfo = object  # type: ignore[attr-defined]
    base_mod.TimeRestriction = object  # type: ignore[attr-defined]
    base_mod.Timetable = object  # type: ignore[attr-defined]
    plugins_mod = types.ModuleType("airflow.plugins_manager")
    plugins_mod.AirflowPlugin = object  # type: ignore[attr-defined]

    for name, mod in (
        ("airflow", airflow_mod),
        ("airflow.timetables", timetables_pkg),
        ("airflow.timetables.base", base_mod),
        ("airflow.plugins_manager", plugins_mod),
    ):
        monkeypatch.setitem(sys.modules, name, mod)
    sys.modules.pop("dagfoundry_plugins.plugin", None)

    plugin_mod = importlib.import_module("dagfoundry_plugins.plugin")
    assert len(plugin_mod.DagFoundrySharedPlugin.listeners) == 1
    assert isinstance(plugin_mod.DagFoundrySharedPlugin.listeners[0], PipelineRunListener)


def test_container_run_state_store_dispatches_tracking_record_without_db_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    dispatched: list[dict[str, Any]] = []

    def fake_runner(_runtime: ContainerRuntime, request_json: str) -> str:
        req = json.loads(request_json)
        dispatched.append(req)
        return "DF_RESULT " + json.dumps(
            {
                "protocol": 1,
                "operation": req["operation"],
                "attempt_id": req["context"]["attempt_id"],
                "outputs": {
                    "receipt": {"target": req["bindings"]["target"], "key": "a" * 64},
                },
                "metrics": {"records_upserted": 1},
            }
        )

    runtime = ContainerRuntime(
        image="dagfoundry-container:dev",
        environment="prod",
        release="rel-9",
        allowed_targets=("tracking_write",),
    )
    store = ContainerRunStateStore(runtime, target="tracking_write", runner=fake_runner)
    listener = PipelineRunListener(store=store, environment="prod", release="rel-9")

    dag_run = SimpleNamespace(dag_id="nyse_etl", run_id="scheduled__2026-07-02")
    ti = SimpleNamespace(
        dag_id="nyse_etl",
        run_id="scheduled__2026-07-02",
        task_id="extract",
        map_index=-1,
        try_number=1,
        task=SimpleNamespace(operation="database.extract@1"),
    )
    listener.on_dag_run_running(dag_run)
    listener.on_task_instance_running(None, ti)
    listener.on_task_instance_success(None, ti)
    listener.on_dag_run_success(dag_run)

    assert len(dispatched) == 5
    assert all(req["operation"] == TRACKING_OPERATION for req in dispatched)
    assert all(
        req["bindings"] == {"store": "staging", "target": "tracking_write"} for req in dispatched
    )
    assert dispatched[0]["arguments"]["record_kind"] == "pipeline_run"
    assert dispatched[0]["arguments"]["state"] == "running"
    assert dispatched[2]["arguments"]["record_kind"] == "task_attempt"
    assert dispatched[2]["arguments"]["operation_ref"] == "database.extract@1"
    assert dispatched[-1]["arguments"]["record_kind"] == "pipeline_run"
    assert dispatched[-1]["arguments"]["state"] == "success"

    monkeypatch.setenv(TRACKING_IMAGE_ENV, "dagfoundry-container:prod")
    monkeypatch.delenv(TRACKING_DB_URL_ENV, raising=False)
    resolved = store_from_env()
    assert isinstance(resolved, ContainerRunStateStore)
    assert resolved.runtime.image == "dagfoundry-container:prod"
