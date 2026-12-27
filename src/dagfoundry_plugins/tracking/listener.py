"""Airflow Listener that tracks every DAG run and task attempt in a RunStateStore."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from typing import Any, TypeVar

from dagfoundry_plugins.tracking.models import (
    PipelineRunRecord,
    RunState,
    TaskAttemptRecord,
    make_pipeline_run_id,
    make_task_attempt_id,
    utc_now,
)
from dagfoundry_plugins.tracking.store import RunStateStore, store_from_env

logger = logging.getLogger(__name__)

_F = TypeVar("_F", bound=Callable[..., Any])

try:
    from airflow.listeners import hookimpl as _airflow_hookimpl
except ImportError:  # pragma: no cover - offline environments without Airflow

    def _airflow_hookimpl(func: _F) -> _F:
        return func


hookimpl: Callable[[_F], _F] = _airflow_hookimpl


class PipelineRunListener:
    """Airflow plugin listener that records pipeline run and task attempt transitions."""

    def __init__(
        self,
        *,
        store: RunStateStore | None = None,
        environment: str | None = None,
        release: str | None = None,
    ) -> None:
        self._store = store
        self._environment = environment
        self._release = release

    def _resolve_store(self) -> RunStateStore | None:
        if self._store is None:
            self._store = store_from_env()
        return self._store

    def _resolve_environment(self) -> str:
        return self._environment or os.environ.get("DAGFOUNDRY_ENVIRONMENT", "default")

    def _resolve_release(self) -> str | None:
        return self._release if self._release is not None else os.environ.get("DAGFOUNDRY_RELEASE")

    def _record_dag_run(
        self,
        dag_run: Any,
        state: RunState,
        *,
        error_message: str | None = None,
    ) -> None:
        store = self._resolve_store()
        if store is None:
            return
        try:
            env = self._resolve_environment()
            dag_id = str(getattr(dag_run, "dag_id", "unknown_dag"))
            run_id = str(getattr(dag_run, "run_id", "unknown_run"))
            now = utc_now()
            record = PipelineRunRecord(
                pipeline_run_id=make_pipeline_run_id(env, dag_id, run_id),
                environment=env,
                release=self._resolve_release(),
                dag_id=dag_id,
                airflow_run_id=run_id,
                state=state,
                data_interval_start=getattr(dag_run, "data_interval_start", None),
                data_interval_end=getattr(dag_run, "data_interval_end", None),
                started_at=now if state is RunState.RUNNING else None,
                finished_at=now if state in (RunState.SUCCESS, RunState.FAILED) else None,
                error_message=error_message,
            )
            store.upsert_pipeline_run(record)
        except Exception:
            logger.warning("Failed to record pipeline run state.", exc_info=True)

    def _record_task_instance(
        self,
        task_instance: Any,
        state: RunState,
        *,
        error_message: str | None = None,
    ) -> None:
        store = self._resolve_store()
        if store is None:
            return
        try:
            env = self._resolve_environment()
            dag_id = str(getattr(task_instance, "dag_id", "unknown_dag"))
            run_id = str(getattr(task_instance, "run_id", "unknown_run"))
            task_id = str(getattr(task_instance, "task_id", "unknown_task"))
            map_index = int(getattr(task_instance, "map_index", -1) or -1)
            try_number = int(getattr(task_instance, "try_number", 1) or 1)
            task = getattr(task_instance, "task", None)
            operation = getattr(task, "operation", None)
            now = utc_now()

            pipeline_run_id = make_pipeline_run_id(env, dag_id, run_id)
            if state is RunState.RUNNING:
                # Ensure parent pipeline_run row exists even if task starts before dag_run hook.
                store.upsert_pipeline_run(
                    PipelineRunRecord(
                        pipeline_run_id=pipeline_run_id,
                        environment=env,
                        release=self._resolve_release(),
                        dag_id=dag_id,
                        airflow_run_id=run_id,
                        state=RunState.RUNNING,
                        started_at=now,
                    )
                )

            attempt = TaskAttemptRecord(
                attempt_id=make_task_attempt_id(pipeline_run_id, task_id, map_index, try_number),
                pipeline_run_id=pipeline_run_id,
                task_id=task_id,
                map_index=map_index,
                try_number=try_number,
                operation=str(operation) if isinstance(operation, str) else None,
                state=state,
                started_at=now if state is RunState.RUNNING else None,
                finished_at=now if state in (RunState.SUCCESS, RunState.FAILED) else None,
                error_message=error_message,
            )
            store.upsert_task_attempt(attempt)
        except Exception:
            logger.warning("Failed to record task attempt state.", exc_info=True)

    @hookimpl
    def on_dag_run_running(self, dag_run: Any, msg: str = "") -> None:
        self._record_dag_run(dag_run, RunState.RUNNING)

    @hookimpl
    def on_dag_run_success(self, dag_run: Any, msg: str = "") -> None:
        self._record_dag_run(dag_run, RunState.SUCCESS)

    @hookimpl
    def on_dag_run_failed(self, dag_run: Any, msg: str = "") -> None:
        self._record_dag_run(dag_run, RunState.FAILED, error_message=msg or None)

    @hookimpl
    def on_task_instance_running(
        self, previous_state: Any, task_instance: Any, *_args: Any, **_kwargs: Any
    ) -> None:
        self._record_task_instance(task_instance, RunState.RUNNING)

    @hookimpl
    def on_task_instance_success(
        self, previous_state: Any, task_instance: Any, *_args: Any, **_kwargs: Any
    ) -> None:
        self._record_task_instance(task_instance, RunState.SUCCESS)

    @hookimpl
    def on_task_instance_failed(
        self,
        previous_state: Any,
        task_instance: Any,
        error: Any = None,
        *_args: Any,
        **_kwargs: Any,
    ) -> None:
        self._record_task_instance(
            task_instance,
            RunState.FAILED,
            error_message=str(error) if error is not None else None,
        )
