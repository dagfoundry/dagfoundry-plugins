"""Models and deterministic identifiers for pipeline run state tracking."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict

# Fixed namespace UUIDv5 for deriving deterministic DagFoundry pipeline_run_id values.
_RUN_ID_NAMESPACE = uuid.UUID("7f3b6a90-2d4c-4c8b-9f1a-0e5d3a7c8b12")


class RunState(StrEnum):
    """Lifecycle state of a pipeline run or task attempt."""

    QUEUED = "queued"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"


def utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def map_index_of(task_instance: Any) -> int:
    """Return the map index, or -1 for an unmapped task. Index 0 is the first mapped task."""
    map_index = getattr(task_instance, "map_index", None)
    return -1 if map_index is None else int(map_index)


def make_pipeline_run_id(environment: str, dag_id: str, airflow_run_id: str) -> str:
    """Return a deterministic unique UUID for `(environment, dag_id, airflow_run_id)`."""
    return str(uuid.uuid5(_RUN_ID_NAMESPACE, f"{environment}:{dag_id}:{airflow_run_id}"))


def make_task_attempt_id(
    pipeline_run_id: str, task_id: str, map_index: int = -1, try_number: int = 1
) -> str:
    """Return a deterministic unique UUID for one task attempt within a pipeline run."""
    return str(
        uuid.uuid5(_RUN_ID_NAMESPACE, f"{pipeline_run_id}:{task_id}:{map_index}:{try_number}")
    )


class _StrictRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class PipelineRunRecord(_StrictRecord):
    """State snapshot of a single pipeline (DAG) run."""

    pipeline_run_id: str
    environment: str
    dag_id: str
    airflow_run_id: str
    state: RunState
    release: str | None = None
    data_interval_start: datetime | None = None
    data_interval_end: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error_message: str | None = None


class TaskAttemptRecord(_StrictRecord):
    """State snapshot of one task attempt inside a pipeline run."""

    attempt_id: str
    pipeline_run_id: str
    task_id: str
    state: RunState
    map_index: int = -1
    try_number: int = 1
    operation: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    outputs: dict[str, Any] | None = None
    error_message: str | None = None
