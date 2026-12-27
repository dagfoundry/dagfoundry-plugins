"""Persistent SQLAlchemy store for pipeline run and task attempt state."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from typing import Any, Protocol

from sqlalchemy import (
    Column,
    DateTime,
    Engine,
    ForeignKey,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    select,
)

from dagfoundry_plugins.tracking.models import PipelineRunRecord, RunState, TaskAttemptRecord

TRACKING_DB_URL_ENV = "DAGFOUNDRY_TRACKING_DB_URL"


class RunStateStore(Protocol):
    """Port for persisting and querying pipeline run and task attempt states."""

    def upsert_pipeline_run(self, record: PipelineRunRecord) -> None: ...

    def upsert_task_attempt(self, record: TaskAttemptRecord) -> None: ...

    def get_pipeline_run(self, pipeline_run_id: str) -> PipelineRunRecord | None: ...

    def list_pipeline_runs(
        self,
        *,
        dag_id: str | None = None,
        state: RunState | None = None,
        limit: int = 100,
    ) -> list[PipelineRunRecord]: ...

    def list_task_attempts(self, pipeline_run_id: str) -> list[TaskAttemptRecord]: ...


_METADATA = MetaData()

_PIPELINE_RUNS = Table(
    "df_pipeline_runs",
    _METADATA,
    Column("pipeline_run_id", String(64), primary_key=True),
    Column("environment", String(128), nullable=False, index=True),
    Column("release", String(128), nullable=True),
    Column("dag_id", String(250), nullable=False, index=True),
    Column("airflow_run_id", String(250), nullable=False),
    Column("state", String(32), nullable=False, index=True),
    Column("data_interval_start", DateTime(timezone=True), nullable=True),
    Column("data_interval_end", DateTime(timezone=True), nullable=True),
    Column("started_at", DateTime(timezone=True), nullable=True),
    Column("finished_at", DateTime(timezone=True), nullable=True),
    Column("error_message", Text, nullable=True),
)

_TASK_ATTEMPTS = Table(
    "df_task_attempts",
    _METADATA,
    Column("attempt_id", String(64), primary_key=True),
    Column(
        "pipeline_run_id",
        String(64),
        ForeignKey("df_pipeline_runs.pipeline_run_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    ),
    Column("task_id", String(250), nullable=False),
    Column("map_index", Integer, nullable=False, default=-1),
    Column("try_number", Integer, nullable=False, default=1),
    Column("operation", String(250), nullable=True),
    Column("state", String(32), nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=True),
    Column("finished_at", DateTime(timezone=True), nullable=True),
    Column("outputs_json", Text, nullable=True),
    Column("error_message", Text, nullable=True),
)


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


class SqlRunStateStore:
    """SQLAlchemy-backed RunStateStore (works with SQLite, PostgreSQL, MySQL, etc.)."""

    def __init__(self, url_or_engine: str | Engine, *, auto_create: bool = True) -> None:
        self._engine: Engine = (
            create_engine(url_or_engine) if isinstance(url_or_engine, str) else url_or_engine
        )
        if auto_create:
            self.initialize()

    def initialize(self) -> None:
        """Create tracking tables if they do not exist."""
        _METADATA.create_all(self._engine)

    def upsert_pipeline_run(self, record: PipelineRunRecord) -> None:
        with self._engine.begin() as conn:
            existing = (
                conn.execute(
                    select(_PIPELINE_RUNS).where(
                        _PIPELINE_RUNS.c.pipeline_run_id == record.pipeline_run_id
                    )
                )
                .mappings()
                .first()
            )
            values: dict[str, Any] = {
                "environment": record.environment,
                "release": record.release
                if record.release is not None
                else (existing["release"] if existing else None),
                "dag_id": record.dag_id,
                "airflow_run_id": record.airflow_run_id,
                "state": record.state.value,
                "data_interval_start": record.data_interval_start
                if record.data_interval_start is not None
                else (existing["data_interval_start"] if existing else None),
                "data_interval_end": record.data_interval_end
                if record.data_interval_end is not None
                else (existing["data_interval_end"] if existing else None),
                "started_at": (
                    existing["started_at"] if existing and existing["started_at"] else None
                )
                or record.started_at,
                "finished_at": record.finished_at
                if record.finished_at is not None
                else (existing["finished_at"] if existing else None),
                "error_message": record.error_message
                if record.error_message is not None
                else (existing["error_message"] if existing else None),
            }
            if existing is None:
                conn.execute(
                    _PIPELINE_RUNS.insert().values(pipeline_run_id=record.pipeline_run_id, **values)
                )
            else:
                conn.execute(
                    _PIPELINE_RUNS.update()
                    .where(_PIPELINE_RUNS.c.pipeline_run_id == record.pipeline_run_id)
                    .values(**values)
                )

    def upsert_task_attempt(self, record: TaskAttemptRecord) -> None:
        with self._engine.begin() as conn:
            existing = (
                conn.execute(
                    select(_TASK_ATTEMPTS).where(_TASK_ATTEMPTS.c.attempt_id == record.attempt_id)
                )
                .mappings()
                .first()
            )
            outputs_json = (
                json.dumps(record.outputs, sort_keys=True)
                if record.outputs is not None
                else (existing["outputs_json"] if existing else None)
            )
            values: dict[str, Any] = {
                "pipeline_run_id": record.pipeline_run_id,
                "task_id": record.task_id,
                "map_index": record.map_index,
                "try_number": record.try_number,
                "operation": record.operation
                if record.operation is not None
                else (existing["operation"] if existing else None),
                "state": record.state.value,
                "started_at": (
                    existing["started_at"] if existing and existing["started_at"] else None
                )
                or record.started_at,
                "finished_at": record.finished_at
                if record.finished_at is not None
                else (existing["finished_at"] if existing else None),
                "outputs_json": outputs_json,
                "error_message": record.error_message
                if record.error_message is not None
                else (existing["error_message"] if existing else None),
            }
            if existing is None:
                conn.execute(_TASK_ATTEMPTS.insert().values(attempt_id=record.attempt_id, **values))
            else:
                conn.execute(
                    _TASK_ATTEMPTS.update()
                    .where(_TASK_ATTEMPTS.c.attempt_id == record.attempt_id)
                    .values(**values)
                )

    def get_pipeline_run(self, pipeline_run_id: str) -> PipelineRunRecord | None:
        with self._engine.connect() as conn:
            row = (
                conn.execute(
                    select(_PIPELINE_RUNS).where(
                        _PIPELINE_RUNS.c.pipeline_run_id == pipeline_run_id
                    )
                )
                .mappings()
                .first()
            )
        return None if row is None else self._to_pipeline_record(row)

    def list_pipeline_runs(
        self,
        *,
        dag_id: str | None = None,
        state: RunState | None = None,
        limit: int = 100,
    ) -> list[PipelineRunRecord]:
        stmt = select(_PIPELINE_RUNS).order_by(_PIPELINE_RUNS.c.started_at.desc()).limit(limit)
        if dag_id is not None:
            stmt = stmt.where(_PIPELINE_RUNS.c.dag_id == dag_id)
        if state is not None:
            stmt = stmt.where(_PIPELINE_RUNS.c.state == state.value)
        with self._engine.connect() as conn:
            rows = conn.execute(stmt).mappings().all()
        return [self._to_pipeline_record(row) for row in rows]

    def list_task_attempts(self, pipeline_run_id: str) -> list[TaskAttemptRecord]:
        stmt = (
            select(_TASK_ATTEMPTS)
            .where(_TASK_ATTEMPTS.c.pipeline_run_id == pipeline_run_id)
            .order_by(_TASK_ATTEMPTS.c.started_at.asc(), _TASK_ATTEMPTS.c.task_id.asc())
        )
        with self._engine.connect() as conn:
            rows = conn.execute(stmt).mappings().all()
        return [self._to_task_record(row) for row in rows]

    @staticmethod
    def _to_pipeline_record(row: Any) -> PipelineRunRecord:
        return PipelineRunRecord(
            pipeline_run_id=str(row["pipeline_run_id"]),
            environment=str(row["environment"]),
            release=row["release"],
            dag_id=str(row["dag_id"]),
            airflow_run_id=str(row["airflow_run_id"]),
            state=RunState(str(row["state"])),
            data_interval_start=_as_utc(row["data_interval_start"]),
            data_interval_end=_as_utc(row["data_interval_end"]),
            started_at=_as_utc(row["started_at"]),
            finished_at=_as_utc(row["finished_at"]),
            error_message=row["error_message"],
        )

    @staticmethod
    def _to_task_record(row: Any) -> TaskAttemptRecord:
        outputs = json.loads(row["outputs_json"]) if row["outputs_json"] else None
        return TaskAttemptRecord(
            attempt_id=str(row["attempt_id"]),
            pipeline_run_id=str(row["pipeline_run_id"]),
            task_id=str(row["task_id"]),
            map_index=int(row["map_index"]),
            try_number=int(row["try_number"]),
            operation=row["operation"],
            state=RunState(str(row["state"])),
            started_at=_as_utc(row["started_at"]),
            finished_at=_as_utc(row["finished_at"]),
            outputs=outputs,
            error_message=row["error_message"],
        )


def store_from_env(env_var: str = TRACKING_DB_URL_ENV) -> RunStateStore | None:
    """Resolve a RunStateStore from env, preferring container-based tracking over direct DB."""
    from dagfoundry_plugins.tracking.container_store import container_store_from_env

    container_store = container_store_from_env()
    if container_store is not None:
        return container_store
    url = os.environ.get(env_var, "").strip()
    if not url:
        return None
    return SqlRunStateStore(url)
