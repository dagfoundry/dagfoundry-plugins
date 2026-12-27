"""Tracked `@dag` decorator and `attach_run_tracking` helper for per-DAG run tracking."""

from __future__ import annotations

import logging
import os
from collections.abc import Callable, Mapping
from functools import wraps
from typing import Any, cast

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


def _chain_callback(
    existing: Any, added: Callable[[Mapping[str, Any]], None]
) -> list[Callable[[Mapping[str, Any]], None]]:
    if existing is None:
        return [added]
    if isinstance(existing, list):
        return [*existing, added]
    return [existing, added]


def _extract_ids(context: Mapping[str, Any]) -> tuple[str, str, Any, Any]:
    dag_run = context.get("dag_run")
    ti = context.get("ti") or context.get("task_instance")
    dag = context.get("dag")
    dag_id = str(
        getattr(dag_run, "dag_id", None)
        or getattr(ti, "dag_id", None)
        or getattr(dag, "dag_id", None)
        or "unknown_dag"
    )
    run_id = str(
        getattr(dag_run, "run_id", None)
        or getattr(ti, "run_id", None)
        or context.get("run_id")
        or "unknown_run"
    )
    return dag_id, run_id, dag_run, ti


def attach_run_tracking(
    dag: Any,
    *,
    store: RunStateStore | None = None,
    environment: str | None = None,
    release: str | None = None,
) -> Any:
    """Attach DAG and task lifecycle callbacks to record run state under a unique pipeline_run_id."""
    resolved_store_box: list[RunStateStore | None] = [store]

    def get_store() -> RunStateStore | None:
        if resolved_store_box[0] is None:
            resolved_store_box[0] = store_from_env()
        return resolved_store_box[0]

    def env_name() -> str:
        return environment or os.environ.get("DAGFOUNDRY_ENVIRONMENT", "default")

    def release_name() -> str | None:
        return release if release is not None else os.environ.get("DAGFOUNDRY_RELEASE")

    def _record_dag(context: Mapping[str, Any], state: RunState) -> None:
        active_store = get_store()
        if active_store is None:
            return
        try:
            env = env_name()
            dag_id, run_id, dag_run, _ = _extract_ids(context)
            now = utc_now()
            exc = context.get("exception")
            active_store.upsert_pipeline_run(
                PipelineRunRecord(
                    pipeline_run_id=make_pipeline_run_id(env, dag_id, run_id),
                    environment=env,
                    release=release_name(),
                    dag_id=dag_id,
                    airflow_run_id=run_id,
                    state=state,
                    data_interval_start=getattr(dag_run, "data_interval_start", None),
                    data_interval_end=getattr(dag_run, "data_interval_end", None),
                    started_at=now if state is RunState.RUNNING else None,
                    finished_at=now if state in (RunState.SUCCESS, RunState.FAILED) else None,
                    error_message=str(exc) if exc is not None else None,
                )
            )
        except Exception:
            logger.warning("Failed to record DAG run state via callback.", exc_info=True)

    def _record_task(context: Mapping[str, Any], state: RunState) -> None:
        active_store = get_store()
        if active_store is None:
            return
        try:
            env = env_name()
            dag_id, run_id, dag_run, ti = _extract_ids(context)
            task_id = str(getattr(ti, "task_id", None) or "unknown_task")
            map_index = int(getattr(ti, "map_index", -1) or -1)
            try_number = int(getattr(ti, "try_number", 1) or 1)
            task = getattr(ti, "task", None) or context.get("task")
            operation = getattr(task, "operation", None)
            now = utc_now()
            pipeline_run_id = make_pipeline_run_id(env, dag_id, run_id)

            if state is RunState.RUNNING:
                active_store.upsert_pipeline_run(
                    PipelineRunRecord(
                        pipeline_run_id=pipeline_run_id,
                        environment=env,
                        release=release_name(),
                        dag_id=dag_id,
                        airflow_run_id=run_id,
                        state=RunState.RUNNING,
                        data_interval_start=getattr(dag_run, "data_interval_start", None),
                        data_interval_end=getattr(dag_run, "data_interval_end", None),
                        started_at=now,
                    )
                )

            exc = context.get("exception")
            active_store.upsert_task_attempt(
                TaskAttemptRecord(
                    attempt_id=make_task_attempt_id(
                        pipeline_run_id, task_id, map_index, try_number
                    ),
                    pipeline_run_id=pipeline_run_id,
                    task_id=task_id,
                    map_index=map_index,
                    try_number=try_number,
                    operation=str(operation) if isinstance(operation, str) else None,
                    state=state,
                    started_at=now if state is RunState.RUNNING else None,
                    finished_at=now if state in (RunState.SUCCESS, RunState.FAILED) else None,
                    error_message=str(exc) if exc is not None else None,
                )
            )
        except Exception:
            logger.warning("Failed to record task state via callback.", exc_info=True)

    def on_dag_success(context: Mapping[str, Any]) -> None:
        _record_dag(context, RunState.SUCCESS)

    def on_dag_failure(context: Mapping[str, Any]) -> None:
        _record_dag(context, RunState.FAILED)

    def on_task_execute(context: Mapping[str, Any]) -> None:
        _record_task(context, RunState.RUNNING)

    def on_task_success(context: Mapping[str, Any]) -> None:
        _record_task(context, RunState.SUCCESS)

    def on_task_failure(context: Mapping[str, Any]) -> None:
        _record_task(context, RunState.FAILED)

    dag.on_success_callback = _chain_callback(
        getattr(dag, "on_success_callback", None), on_dag_success
    )
    dag.on_failure_callback = _chain_callback(
        getattr(dag, "on_failure_callback", None), on_dag_failure
    )

    for task in getattr(dag, "tasks", ()):
        task.on_execute_callback = _chain_callback(
            getattr(task, "on_execute_callback", None), on_task_execute
        )
        task.on_success_callback = _chain_callback(
            getattr(task, "on_success_callback", None), on_task_success
        )
        task.on_failure_callback = _chain_callback(
            getattr(task, "on_failure_callback", None), on_task_failure
        )

    return dag


def _load_airflow_dag_decorator() -> Callable[..., Any]:
    try:
        from airflow.sdk import dag as airflow_dag
    except ImportError:
        from airflow.decorators import dag as airflow_dag
    return cast(Callable[..., Any], airflow_dag)


def tracked_dag(
    *,
    store: RunStateStore | None = None,
    environment: str | None = None,
    release: str | None = None,
    **dag_kwargs: Any,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Wrap Airflow's `@dag` decorator to automatically track pipeline run & task state."""
    base_decorator = _load_airflow_dag_decorator()(**dag_kwargs)

    def decorate(func: Callable[..., Any]) -> Callable[..., Any]:
        dag_factory = base_decorator(func)

        @wraps(dag_factory)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            built_dag = dag_factory(*args, **kwargs)
            return attach_run_tracking(
                built_dag,
                store=store,
                environment=environment,
                release=release,
            )

        return wrapper

    return decorate
