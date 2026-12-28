"""RunStateStore that delegates DB writes to `dagfoundry-container` (`tracking.record@1`).

Airflow never holds database credentials or opens a database connection; it only launches the
approved container image with a Protocol v1 `tracking.record@1` request and verifies `DF_RESULT`.
"""

from __future__ import annotations

import csv
import io
import json
import os
import subprocess
import uuid
from collections.abc import Callable, Mapping
from typing import Any

from dagfoundry_plugins.protocol import (
    ContainerProtocolError,
    ContainerRuntime,
    build_request,
    parse_result,
)
from dagfoundry_plugins.tracking.models import PipelineRunRecord, RunState, TaskAttemptRecord

TRACKING_OPERATION = "tracking.record@1"
TRACKING_IMAGE_ENV = "DAGFOUNDRY_TRACKING_IMAGE"
TRACKING_TARGET_ENV = "DAGFOUNDRY_TRACKING_TARGET"
TRACKING_RUNTIME_JSON_ENV = "DAGFOUNDRY_TRACKING_RUNTIME_JSON"

ContainerRunner = Callable[[ContainerRuntime, str], str]


def _mount_option(mount: Mapping[str, Any]) -> str:
    """Convert a Docker API mount, as DockerOperator takes it, to a `docker run --mount` value."""
    settings = {
        str(name).lower(): value for name, value in mount.items() if value not in (None, "", {})
    }
    target = settings.pop("target", None)
    if not target:
        raise ContainerProtocolError("A tracking container mount needs a Target.")
    fields = [f"type={settings.pop('type', 'volume')}"]
    source = settings.pop("source", None)
    if source:
        fields.append(f"source={source}")
    fields.append(f"target={target}")
    if settings.pop("readonly", False):
        fields.append("readonly")
    if settings:
        raise ContainerProtocolError(
            f"Unsupported tracking container mount settings: {', '.join(sorted(settings))}."
        )
    # Docker reads the value as one CSV record, so a path that contains a comma needs quotes.
    line = io.StringIO()
    csv.writer(line, lineterminator="").writerow(fields)
    return line.getvalue()


def _default_docker_runner(runtime: ContainerRuntime, request_json: str) -> str:
    """Invoke `docker run --rm ... <image> run` and return the final output line."""
    cmd: list[str] = ["docker", "run", "--rm"]
    if runtime.network_mode:
        cmd.extend(["--network", runtime.network_mode])
    for mount in runtime.mounts:
        cmd.extend(["--mount", _mount_option(mount)])
    for key, value in runtime.environment_vars.items():
        cmd.extend(["-e", f"{key}={value}"])
    cmd.extend(["-e", f"DAGFOUNDRY_REQUEST={request_json}"])
    cmd.extend([runtime.image, "run"])

    env = dict(os.environ)
    if runtime.docker_url:
        env["DOCKER_HOST"] = runtime.docker_url

    completed = subprocess.run(
        cmd,
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    if completed.returncode != 0:
        raise ContainerProtocolError(
            f"Tracking container exited with status {completed.returncode}: "
            f"{completed.stderr.strip()}"
        )
    lines = [line for line in completed.stdout.splitlines() if line.strip()]
    if not lines:
        raise ContainerProtocolError("Tracking container produced no output.")
    return lines[-1]


class ContainerRunStateStore:
    """RunStateStore that updates the tracking DB exclusively through `dagfoundry-container`."""

    def __init__(
        self,
        runtime: ContainerRuntime | Mapping[str, Any],
        *,
        target: str = "tracking_write",
        database: str | None = None,
        runner: ContainerRunner | None = None,
    ) -> None:
        self.runtime = ContainerRuntime.from_value(runtime)
        self.target = target
        self.database = database
        self._runner: ContainerRunner = runner or _default_docker_runner

    def _dispatch(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        map_index: int,
        try_number: int,
        arguments: dict[str, Any],
    ) -> dict[str, Any]:
        attempt_id = f"track-{uuid.uuid4().hex[:16]}"
        cleaned_args = {key: value for key, value in arguments.items() if value is not None}
        if self.database is not None:
            cleaned_args["database"] = self.database

        request_json = build_request(
            runtime=self.runtime,
            operation=TRACKING_OPERATION,
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
            try_number=try_number,
            attempt_id=attempt_id,
            arguments=cleaned_args,
            inputs={},
            bindings={"target": self.target},
        )
        raw_output = self._runner(self.runtime, request_json)
        return parse_result(
            raw_output,
            expected_operation=TRACKING_OPERATION,
            expected_attempt_id=attempt_id,
            allowed_targets=self.runtime.effective_allowed_targets(),
            expected_ports=("receipt",),
        )

    def upsert_pipeline_run(self, record: PipelineRunRecord) -> None:
        self._dispatch(
            dag_id=record.dag_id,
            run_id=record.airflow_run_id,
            task_id="__pipeline_run__",
            map_index=-1,
            try_number=1,
            arguments={
                "record_kind": "pipeline_run",
                "pipeline_run_id": record.pipeline_run_id,
                "environment": record.environment,
                "release": record.release,
                "dag_id": record.dag_id,
                "airflow_run_id": record.airflow_run_id,
                "state": record.state.value,
                "data_interval_start": (
                    record.data_interval_start.isoformat()
                    if record.data_interval_start is not None
                    else None
                ),
                "data_interval_end": (
                    record.data_interval_end.isoformat()
                    if record.data_interval_end is not None
                    else None
                ),
                "started_at": record.started_at.isoformat() if record.started_at else None,
                "finished_at": record.finished_at.isoformat() if record.finished_at else None,
                "error_message": record.error_message,
            },
        )

    def upsert_task_attempt(self, record: TaskAttemptRecord) -> None:
        self._dispatch(
            dag_id="tracking",
            run_id=record.pipeline_run_id,
            task_id=record.task_id,
            map_index=record.map_index,
            try_number=record.try_number,
            arguments={
                "record_kind": "task_attempt",
                "pipeline_run_id": record.pipeline_run_id,
                "attempt_id": record.attempt_id,
                "task_id": record.task_id,
                "map_index": record.map_index,
                "try_number": record.try_number,
                "operation_ref": record.operation,
                "state": record.state.value,
                "started_at": record.started_at.isoformat() if record.started_at else None,
                "finished_at": record.finished_at.isoformat() if record.finished_at else None,
                "outputs_json": (
                    json.dumps(record.outputs, sort_keys=True)
                    if record.outputs is not None
                    else None
                ),
                "error_message": record.error_message,
            },
        )

    def get_pipeline_run(self, pipeline_run_id: str) -> PipelineRunRecord | None:
        raise NotImplementedError(
            "ContainerRunStateStore is write-only from Airflow; query the tracking database "
            "from an authorized service or container."
        )

    def list_pipeline_runs(
        self,
        *,
        dag_id: str | None = None,
        state: RunState | None = None,
        limit: int = 100,
    ) -> list[PipelineRunRecord]:
        raise NotImplementedError(
            "ContainerRunStateStore is write-only from Airflow; query the tracking database "
            "from an authorized service or container."
        )

    def list_task_attempts(self, pipeline_run_id: str) -> list[TaskAttemptRecord]:
        raise NotImplementedError(
            "ContainerRunStateStore is write-only from Airflow; query the tracking database "
            "from an authorized service or container."
        )


def container_store_from_env() -> ContainerRunStateStore | None:
    """Build a ContainerRunStateStore from deployment environment variables, if configured."""
    runtime_json = os.environ.get(TRACKING_RUNTIME_JSON_ENV, "").strip()
    target = os.environ.get(TRACKING_TARGET_ENV, "tracking_write").strip() or "tracking_write"
    if runtime_json:
        data = json.loads(runtime_json)
        return ContainerRunStateStore(data, target=target)

    image = os.environ.get(TRACKING_IMAGE_ENV, "").strip()
    if not image:
        return None
    runtime = ContainerRuntime(
        image=image,
        environment=os.environ.get("DAGFOUNDRY_ENVIRONMENT", "default"),
        release=os.environ.get("DAGFOUNDRY_RELEASE", "unreleased"),
    )
    return ContainerRunStateStore(runtime, target=target)
