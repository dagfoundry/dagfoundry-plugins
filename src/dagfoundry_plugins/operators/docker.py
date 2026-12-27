"""DockerOperator subclass that speaks dagfoundry-container Protocol v1."""

from __future__ import annotations

import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from airflow.providers.docker.operators.docker import DockerOperator

from dagfoundry_plugins.protocol import (
    ContainerRuntime,
    build_request,
    parse_result,
    validate_operation_id,
)


class DagFoundryDockerOperator(DockerOperator):  # type: ignore[misc]
    """Run one versioned DagFoundry container operation and return validated outputs."""

    template_fields: Sequence[str] = (
        *getattr(DockerOperator, "template_fields", ()),
        "inputs",
        "arguments",
    )

    def __init__(
        self,
        *,
        task_id: str,
        runtime: ContainerRuntime | Mapping[str, Any],
        operation: str,
        arguments: Mapping[str, Any] | None = None,
        inputs: Mapping[str, Any] | None = None,
        bindings: Mapping[str, str] | None = None,
        expected_outputs: Sequence[str] | None = None,
        **kwargs: Any,
    ) -> None:
        self.runtime = ContainerRuntime.from_value(runtime)
        self.operation = validate_operation_id(operation)
        self.arguments: dict[str, Any] = dict(arguments or {})
        self.inputs: dict[str, Any] = dict(inputs or {})
        self.bindings: dict[str, str] = dict(bindings or {})
        self.expected_outputs: tuple[str, ...] | None = (
            None if expected_outputs is None else tuple(expected_outputs)
        )

        docker_kwargs: dict[str, Any] = {
            "task_id": task_id,
            "image": self.runtime.image,
            "command": ["run"],
            "auto_remove": self.runtime.auto_remove,
            "mount_tmp_dir": self.runtime.mount_tmp_dir,
            "do_xcom_push": True,
            "xcom_all": False,
            "retrieve_output": False,
            "multiple_outputs": True,
            **kwargs,
        }
        if self.runtime.docker_url is not None:
            docker_kwargs.setdefault("docker_url", self.runtime.docker_url)
        if self.runtime.docker_conn_id is not None:
            docker_kwargs.setdefault("docker_conn_id", self.runtime.docker_conn_id)
        if self.runtime.network_mode is not None:
            docker_kwargs.setdefault("network_mode", self.runtime.network_mode)
        if self.runtime.mounts:
            docker_kwargs.setdefault("mounts", list(self.runtime.mounts))

        super().__init__(**docker_kwargs)

    def execute(self, context: Mapping[str, Any]) -> dict[str, Any]:
        """Build the Protocol v1 request, run the container once, and validate DF_RESULT."""
        attempt_id = f"attempt-{uuid.uuid4().hex[:16]}"
        dag_id, run_id, task_id, map_index, try_number = self._extract_run_identity(context)

        request_json = build_request(
            runtime=self.runtime,
            operation=self.operation,
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
            try_number=try_number,
            attempt_id=attempt_id,
            arguments=self.arguments,
            inputs=self.inputs,
            bindings=self.bindings,
        )

        base_env = dict(getattr(self, "environment", None) or {})
        self.environment = {
            **self.runtime.environment_vars,
            **base_env,
            "DAGFOUNDRY_REQUEST": request_json,
        }
        raw_output = super().execute(context)
        return parse_result(
            raw_output,
            expected_operation=self.operation,
            expected_attempt_id=attempt_id,
            allowed_stores=self.runtime.effective_allowed_stores(),
            allowed_targets=self.runtime.effective_allowed_targets(),
            expected_ports=self.expected_outputs,
        )

    def _extract_run_identity(self, context: Mapping[str, Any]) -> tuple[str, str, str, int, int]:
        ti = context.get("ti") or context.get("task_instance")
        dag = context.get("dag")
        dag_run = context.get("dag_run")

        dag_id = (
            getattr(ti, "dag_id", None)
            or getattr(dag, "dag_id", None)
            or getattr(self, "dag_id", None)
            or "unknown_dag"
        )
        run_id = (
            getattr(ti, "run_id", None)
            or getattr(dag_run, "run_id", None)
            or context.get("run_id")
            or "manual"
        )
        task_id = getattr(ti, "task_id", None) or getattr(self, "task_id", "unknown_task")
        map_index = getattr(ti, "map_index", -1)
        try_number = getattr(ti, "try_number", 1)
        return (
            str(dag_id),
            str(run_id),
            str(task_id),
            int(map_index if map_index is not None else -1),
            int(try_number if try_number is not None else 1),
        )
