"""Unit tests for Protocol v1 helpers and DagFoundryDockerOperator."""

from __future__ import annotations

import importlib
import json
import sys
import types
from collections.abc import Mapping
from types import SimpleNamespace
from typing import Any

import pytest

from dagfoundry_plugins.protocol import (
    REQUEST_LIMIT,
    RESULT_LIMIT,
    ContainerProtocolError,
    ContainerRuntime,
    build_request,
    parse_result,
)

MANIFEST = "datasets/" + "a" * 64 + "/manifest.json"
REPORT_MANIFEST = "reports/" + "b" * 64 + "/manifest.json"
RECEIPT_KEY = "c" * 64


def make_runtime(**overrides: Any) -> ContainerRuntime:
    data: dict[str, Any] = {
        "image": "dagfoundry-container:dev",
        "environment": "pilot",
        "release": "rel-001",
        "store": "staging",
        "bindings": {"source": "customers_read"},
        "environment_vars": {"DAGFOUNDRY_DATA_DIR": "/data"},
    }
    data.update(overrides)
    return ContainerRuntime.from_value(data)


def test_runtime_round_trip() -> None:
    runtime = make_runtime(allowed_stores=("staging", "archive"), allowed_targets=("warehouse",))
    reloaded = ContainerRuntime.from_value(runtime.to_dict())
    assert reloaded == runtime
    assert reloaded.effective_allowed_stores() == frozenset({"staging", "archive"})
    assert reloaded.effective_allowed_targets() == frozenset({"warehouse"})


def test_build_request_valid_and_merges_bindings() -> None:
    runtime = make_runtime()
    raw = build_request(
        runtime=runtime,
        operation="database.extract@1",
        dag_id="customer_ingestion",
        run_id="run-001",
        task_id="extract",
        map_index=-1,
        try_number=1,
        attempt_id="attempt-1",
        arguments={"table": "customers"},
        inputs={},
        bindings={"source": "override_read"},
    )
    payload = json.loads(raw)
    assert payload == {
        "protocol": 1,
        "operation": "database.extract@1",
        "context": {
            "environment": "pilot",
            "release": "rel-001",
            "dag_id": "customer_ingestion",
            "run_id": "run-001",
            "task_id": "extract",
            "map_index": -1,
            "try_number": 1,
            "attempt_id": "attempt-1",
        },
        "bindings": {"store": "staging", "source": "override_read"},
        "arguments": {"table": "customers"},
        "inputs": {},
    }


def test_build_request_validates_inputs_and_store_allowlist() -> None:
    runtime = make_runtime()
    raw = build_request(
        runtime=runtime,
        operation="transform.append@1",
        dag_id="orders",
        run_id="run-1",
        task_id="append",
        map_index=-1,
        try_number=1,
        attempt_id="attempt-1",
        inputs={"datasets": [{"store": "staging", "manifest": MANIFEST}]},
    )
    assert json.loads(raw)["inputs"]["datasets"] == [{"store": "staging", "manifest": MANIFEST}]

    with pytest.raises(ContainerProtocolError, match="unauthorized store"):
        build_request(
            runtime=runtime,
            operation="quality.validate@1",
            dag_id="orders",
            run_id="run-1",
            task_id="validate",
            map_index=-1,
            try_number=1,
            attempt_id="attempt-1",
            inputs={"records": {"store": "untrusted", "manifest": MANIFEST}},
        )


def test_build_request_enforces_size_limit() -> None:
    runtime = make_runtime()
    with pytest.raises(ContainerProtocolError, match=str(REQUEST_LIMIT)):
        build_request(
            runtime=runtime,
            operation="database.extract@1",
            dag_id="orders",
            run_id="run-1",
            task_id="extract",
            map_index=-1,
            try_number=1,
            attempt_id="attempt-1",
            arguments={"huge": "x" * REQUEST_LIMIT},
        )


def test_parse_result_validates_records_report_and_receipt() -> None:
    records_line = "DF_RESULT " + json.dumps(
        {
            "protocol": 1,
            "operation": "database.extract@1",
            "attempt_id": "attempt-1",
            "outputs": {"records": {"store": "staging", "manifest": MANIFEST}},
            "metrics": {"rows_written": 100},
        }
    )
    assert parse_result(
        records_line,
        expected_operation="database.extract@1",
        expected_attempt_id="attempt-1",
        allowed_stores={"staging"},
        expected_ports=("records",),
    ) == {"records": {"store": "staging", "manifest": MANIFEST}}

    report_line = "DF_RESULT " + json.dumps(
        {
            "protocol": 1,
            "operation": "report.generate@1",
            "attempt_id": "attempt-2",
            "outputs": {"report": {"store": "staging", "manifest": REPORT_MANIFEST}},
            "metrics": {"rows": 10},
        }
    )
    assert parse_result(
        report_line,
        expected_operation="report.generate@1",
        expected_attempt_id="attempt-2",
        allowed_stores={"staging"},
        expected_ports=("report",),
    ) == {"report": {"store": "staging", "manifest": REPORT_MANIFEST}}

    receipt_line = "DF_RESULT " + json.dumps(
        {
            "protocol": 1,
            "operation": "warehouse.load@1",
            "attempt_id": "attempt-3",
            "outputs": {"receipt": {"target": "warehouse_write", "key": RECEIPT_KEY}},
            "metrics": {"rows_loaded": 100},
        }
    )
    assert parse_result(
        receipt_line,
        expected_operation="warehouse.load@1",
        expected_attempt_id="attempt-3",
        allowed_targets={"warehouse_write"},
        expected_ports=("receipt",),
    ) == {"receipt": {"target": "warehouse_write", "key": RECEIPT_KEY}}


@pytest.mark.parametrize(
    ("raw", "pattern"),
    [
        (None, "did not return a DF_RESULT"),
        ("plain stdout line", "does not start with 'DF_RESULT '"),
        ("DF_RESULT " + "x" * RESULT_LIMIT, str(RESULT_LIMIT)),
        ("DF_RESULT not-json", "Invalid DF_RESULT payload"),
        (
            "DF_RESULT "
            + json.dumps(
                {
                    "protocol": 1,
                    "operation": "other.op@1",
                    "attempt_id": "attempt-1",
                    "outputs": {"records": {"store": "staging", "manifest": MANIFEST}},
                    "metrics": {},
                }
            ),
            "does not match",
        ),
        (
            "DF_RESULT "
            + json.dumps(
                {
                    "protocol": 1,
                    "operation": "database.extract@1",
                    "attempt_id": "wrong-attempt",
                    "outputs": {"records": {"store": "staging", "manifest": MANIFEST}},
                    "metrics": {},
                }
            ),
            "attempt_id",
        ),
        (
            "DF_RESULT "
            + json.dumps(
                {
                    "protocol": 1,
                    "operation": "database.extract@1",
                    "attempt_id": "attempt-1",
                    "outputs": {"records": {"store": "other_store", "manifest": MANIFEST}},
                    "metrics": {},
                }
            ),
            "unauthorized store",
        ),
    ],
)
def test_parse_result_rejects_invalid_payloads(raw: Any, pattern: str) -> None:
    with pytest.raises(ContainerProtocolError, match=pattern):
        parse_result(
            raw,
            expected_operation="database.extract@1",
            expected_attempt_id="attempt-1",
            allowed_stores={"staging"},
            expected_ports=("records",),
        )


def _install_fake_docker_provider(monkeypatch: pytest.MonkeyPatch) -> type[Any]:
    """Install a lightweight stub for airflow.providers.docker.operators.docker."""

    class FakeDockerOperator:
        template_fields = ("command", "environment")

        def __init__(self, **kwargs: Any) -> None:
            self.init_kwargs = kwargs
            self.task_id = kwargs["task_id"]
            self.environment = kwargs.get("environment", {})
            self.next_result: Any = None
            self.executed_contexts: list[Mapping[str, Any]] = []

        def execute(self, context: Mapping[str, Any]) -> Any:
            self.executed_contexts.append(context)
            if callable(self.next_result):
                return self.next_result(self.environment["DAGFOUNDRY_REQUEST"])
            return self.next_result

    airflow_mod = types.ModuleType("airflow")
    providers_mod = types.ModuleType("airflow.providers")
    docker_pkg = types.ModuleType("airflow.providers.docker")
    operators_pkg = types.ModuleType("airflow.providers.docker.operators")
    docker_mod = types.ModuleType("airflow.providers.docker.operators.docker")
    docker_mod.DockerOperator = FakeDockerOperator  # type: ignore[attr-defined]

    for name, mod in (
        ("airflow", airflow_mod),
        ("airflow.providers", providers_mod),
        ("airflow.providers.docker", docker_pkg),
        ("airflow.providers.docker.operators", operators_pkg),
        ("airflow.providers.docker.operators.docker", docker_mod),
    ):
        monkeypatch.setitem(sys.modules, name, mod)
    sys.modules.pop("dagfoundry_plugins.operators.docker", None)
    return FakeDockerOperator


def test_docker_operator_builds_request_and_parses_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_docker_provider(monkeypatch)
    docker_mod = importlib.import_module("dagfoundry_plugins.operators.docker")
    operator_cls = docker_mod.DagFoundryDockerOperator

    assert "inputs" in operator_cls.template_fields
    assert "arguments" in operator_cls.template_fields
    assert "command" in operator_cls.template_fields

    op = operator_cls(
        task_id="extract",
        runtime=make_runtime(docker_url="unix://var/run/docker.sock"),
        operation="database.extract@1",
        arguments={"table": "customers"},
        expected_outputs=("records",),
    )
    assert op.init_kwargs["command"] == ["run"]
    assert op.init_kwargs["image"] == "dagfoundry-container:dev"
    assert op.init_kwargs["mount_tmp_dir"] is False
    assert op.init_kwargs["do_xcom_push"] is True
    assert op.init_kwargs["xcom_all"] is False
    assert op.init_kwargs["retrieve_output"] is False
    assert op.init_kwargs["multiple_outputs"] is True
    assert op.init_kwargs["docker_url"] == "unix://var/run/docker.sock"

    def fake_container(raw_request: str) -> str:
        req = json.loads(raw_request)
        assert req["operation"] == "database.extract@1"
        assert req["context"]["dag_id"] == "customer_ingestion"
        assert req["context"]["run_id"] == "scheduled__2026-01-01"
        assert req["context"]["task_id"] == "extract"
        assert req["context"]["try_number"] == 2
        assert req["arguments"] == {"table": "customers"}
        return "DF_RESULT " + json.dumps(
            {
                "protocol": 1,
                "operation": req["operation"],
                "attempt_id": req["context"]["attempt_id"],
                "outputs": {"records": {"store": "staging", "manifest": MANIFEST}},
                "metrics": {"rows_written": 100},
            }
        )

    op.next_result = fake_container
    context = {
        "ti": SimpleNamespace(
            dag_id="customer_ingestion",
            run_id="scheduled__2026-01-01",
            task_id="extract",
            map_index=-1,
            try_number=2,
        )
    }
    outputs = op.execute(context)
    assert outputs == {"records": {"store": "staging", "manifest": MANIFEST}}
    assert op.environment["DAGFOUNDRY_DATA_DIR"] == "/data"


def test_docker_operator_fails_on_missing_result_line(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fake_docker_provider(monkeypatch)
    docker_mod = importlib.import_module("dagfoundry_plugins.operators.docker")
    op = docker_mod.DagFoundryDockerOperator(
        task_id="extract",
        runtime=make_runtime(),
        operation="database.extract@1",
        arguments={"table": "customers"},
    )
    op.next_result = "some log message without DF_RESULT"
    with pytest.raises(ContainerProtocolError, match="DF_RESULT"):
        op.execute({"run_id": "run-1"})
