"""Protocol v1 request building, runtime configuration, and result verification.

No Airflow imports live here so the protocol layer can be tested and reused offline.
"""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Mapping
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

PROTOCOL_VERSION = 1
REQUEST_LIMIT = 32 * 1024
RESULT_LIMIT = 4 * 1024
RESULT_PREFIX = "DF_RESULT "

_IDENTIFIER_PATTERN = r"^[A-Za-z0-9_][A-Za-z0-9_.:+-]{0,249}$"
_OPERATION_RE = re.compile(r"^[^@\s]+@[1-9][0-9]*$")
_DATASET_MANIFEST_PATTERN = r"^datasets/[0-9a-f]{64}/manifest\.json$"
_REPORT_MANIFEST_PATTERN = r"^reports/[0-9a-f]{64}/manifest\.json$"
_RECEIPT_KEY_PATTERN = r"^[0-9a-f]{64}$"

Identifier = Annotated[str, Field(pattern=_IDENTIFIER_PATTERN)]


class ContainerProtocolError(RuntimeError):
    """Raised when a container request or DF_RESULT payload violates Protocol v1."""


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class ContainerRuntime(_StrictModel):
    """Serializable deployment settings for running dagfoundry-container tasks."""

    image: str = Field(min_length=1)
    environment: Identifier
    release: Identifier
    store: Identifier = "staging"
    bindings: dict[str, Identifier] = Field(default_factory=dict)
    docker_url: str | None = None
    docker_conn_id: str | None = None
    network_mode: str | None = None
    mounts: tuple[dict[str, Any], ...] = ()
    environment_vars: dict[str, str] = Field(default_factory=dict)
    auto_remove: Literal["never", "success", "force"] = "force"
    mount_tmp_dir: bool = False
    allowed_stores: tuple[Identifier, ...] | None = None
    allowed_targets: tuple[Identifier, ...] | None = None

    def effective_allowed_stores(self) -> frozenset[str]:
        """Return the stores a task running under this runtime may reference."""
        if self.allowed_stores is not None:
            return frozenset(self.allowed_stores)
        return frozenset({self.store})

    def effective_allowed_targets(self) -> frozenset[str] | None:
        """Return the allowed targets, or None when any target binding is accepted."""
        if self.allowed_targets is not None:
            return frozenset(self.allowed_targets)
        return None

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable representation."""
        return self.model_dump(mode="json")

    @classmethod
    def from_value(cls, value: ContainerRuntime | Mapping[str, Any]) -> ContainerRuntime:
        """Accept either a ContainerRuntime instance or a plain mapping."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, Mapping):
            raise ContainerProtocolError("runtime must be a ContainerRuntime or mapping.")
        data = dict(value)
        if isinstance(data.get("mounts"), list):
            data["mounts"] = tuple(data["mounts"])
        if isinstance(data.get("allowed_stores"), (list, set, frozenset)):
            data["allowed_stores"] = tuple(data["allowed_stores"])
        if isinstance(data.get("allowed_targets"), (list, set, frozenset)):
            data["allowed_targets"] = tuple(data["allowed_targets"])
        try:
            return cls.model_validate(data)
        except ValidationError as exc:
            raise ContainerProtocolError(f"Invalid container runtime configuration: {exc}") from exc


class _RecordsRef(_StrictModel):
    store: Identifier
    manifest: str = Field(pattern=_DATASET_MANIFEST_PATTERN)


class _ReportRef(_StrictModel):
    store: Identifier
    manifest: str = Field(pattern=_REPORT_MANIFEST_PATTERN)


class _WriteReceipt(_StrictModel):
    target: Identifier
    key: str = Field(pattern=_RECEIPT_KEY_PATTERN)


class _RecordsPort(_StrictModel):
    records: _RecordsRef


class _ReportPort(_StrictModel):
    report: _ReportRef


class _ReceiptPort(_StrictModel):
    receipt: _WriteReceipt


class _ResultEnvelope(_StrictModel):
    protocol: Literal[1]
    operation: str
    attempt_id: Identifier
    outputs: _RecordsPort | _ReportPort | _ReceiptPort
    metrics: dict[str, Annotated[int, Field(ge=0)]]


class _RequestContext(_StrictModel):
    environment: Identifier
    release: Identifier
    dag_id: Identifier
    run_id: Identifier
    task_id: Identifier
    map_index: int = Field(ge=-1)
    try_number: int = Field(ge=1)
    attempt_id: Identifier


def validate_operation_id(operation: str) -> str:
    """Check that an operation reference looks like `<name>@<major_version>`."""
    if not isinstance(operation, str) or not _OPERATION_RE.fullmatch(operation):
        raise ContainerProtocolError(
            f'Invalid operation "{operation}". Expected "<operation>@<major_version>".'
        )
    return operation


def validate_input_references(
    inputs: Mapping[str, Any],
    *,
    allowed_stores: Collection[str] | None = None,
) -> dict[str, Any]:
    """Validate resolved input port references before launching the container."""
    allowed = None if allowed_stores is None else frozenset(allowed_stores)
    validated: dict[str, Any] = {}
    for port, value in inputs.items():
        if not isinstance(port, str) or not port:
            raise ContainerProtocolError("Input port names must be non-empty strings.")
        if isinstance(value, list):
            if not value:
                raise ContainerProtocolError(f'Input port "{port}" cannot be an empty list.')
            validated[port] = [_validate_ref(port, item, allowed) for item in value]
        else:
            validated[port] = _validate_ref(port, value, allowed)
    return validated


def _validate_ref(
    port: str,
    value: Any,
    allowed_stores: frozenset[str] | None,
) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise ContainerProtocolError(f'Input port "{port}" must be a reference mapping.')
    ref: _RecordsRef | _ReportRef
    try:
        if port == "report":
            ref = _ReportRef.model_validate(dict(value))
        else:
            ref = _RecordsRef.model_validate(dict(value))
    except ValidationError as exc:
        raise ContainerProtocolError(f'Invalid reference for input port "{port}": {exc}') from exc
    if allowed_stores is not None and ref.store not in allowed_stores:
        raise ContainerProtocolError(
            f'Input port "{port}" references unauthorized store "{ref.store}".'
        )
    return ref.model_dump()


def build_request(
    *,
    runtime: ContainerRuntime,
    operation: str,
    dag_id: str,
    run_id: str,
    task_id: str,
    map_index: int,
    try_number: int,
    attempt_id: str,
    arguments: Mapping[str, Any] | None = None,
    inputs: Mapping[str, Any] | None = None,
    bindings: Mapping[str, str] | None = None,
) -> str:
    """Build and size-check a Protocol v1 JSON request payload."""
    validate_operation_id(operation)
    try:
        context = _RequestContext(
            environment=runtime.environment,
            release=runtime.release,
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index,
            try_number=try_number,
            attempt_id=attempt_id,
        )
    except ValidationError as exc:
        raise ContainerProtocolError(f"Invalid request context: {exc}") from exc

    merged_bindings: dict[str, str] = {"store": runtime.store, **runtime.bindings}
    if bindings:
        merged_bindings.update(bindings)
    allowed_stores = runtime.effective_allowed_stores()
    if merged_bindings["store"] not in allowed_stores:
        raise ContainerProtocolError(
            f'Binding references unauthorized store "{merged_bindings["store"]}".'
        )
    allowed_targets = runtime.effective_allowed_targets()
    if (
        allowed_targets is not None
        and "target" in merged_bindings
        and merged_bindings["target"] not in allowed_targets
    ):
        raise ContainerProtocolError(
            f'Binding references unauthorized target "{merged_bindings["target"]}".'
        )

    validated_inputs = validate_input_references(inputs or {}, allowed_stores=allowed_stores)
    payload = {
        "protocol": PROTOCOL_VERSION,
        "operation": operation,
        "context": context.model_dump(),
        "bindings": merged_bindings,
        "arguments": dict(arguments or {}),
        "inputs": validated_inputs,
    }
    try:
        encoded = json.dumps(payload, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ContainerProtocolError(f"Request payload is not valid JSON: {exc}") from exc
    if len(encoded.encode("utf-8")) > REQUEST_LIMIT:
        raise ContainerProtocolError(
            f"Request payload exceeds the {REQUEST_LIMIT}-byte Protocol v1 limit."
        )
    return encoded


def parse_result(
    raw_output: Any,
    *,
    expected_operation: str,
    expected_attempt_id: str,
    allowed_stores: Collection[str] | None = None,
    allowed_targets: Collection[str] | None = None,
    expected_ports: Collection[str] | None = None,
) -> dict[str, Any]:
    """Validate a container's final `DF_RESULT {...}` line and return only `outputs`."""
    if not isinstance(raw_output, str):
        raise ContainerProtocolError("Container did not return a DF_RESULT line.")
    line = raw_output.strip()
    if not line.startswith(RESULT_PREFIX):
        raise ContainerProtocolError("Container output does not start with 'DF_RESULT '.")
    if len(line.encode("utf-8")) + 1 > RESULT_LIMIT:
        raise ContainerProtocolError(
            f"Container result exceeds the {RESULT_LIMIT}-byte Protocol v1 limit."
        )

    body = line[len(RESULT_PREFIX) :]
    try:
        data = json.loads(body)
        envelope = _ResultEnvelope.model_validate(data)
    except (json.JSONDecodeError, ValidationError) as exc:
        raise ContainerProtocolError(f"Invalid DF_RESULT payload: {exc}") from exc

    if envelope.operation != expected_operation:
        raise ContainerProtocolError(
            f'Result operation "{envelope.operation}" does not match "{expected_operation}".'
        )
    if envelope.attempt_id != expected_attempt_id:
        raise ContainerProtocolError(
            f'Result attempt_id "{envelope.attempt_id}" does not match "{expected_attempt_id}".'
        )

    outputs = envelope.outputs.model_dump()
    if expected_ports is not None and set(outputs.keys()) != set(expected_ports):
        raise ContainerProtocolError(
            f"Result ports {sorted(outputs)} do not match expected {sorted(expected_ports)}."
        )

    allowed_store_set = None if allowed_stores is None else frozenset(allowed_stores)
    allowed_target_set = None if allowed_targets is None else frozenset(allowed_targets)
    if isinstance(envelope.outputs, (_RecordsPort, _ReportPort)):
        store = (
            envelope.outputs.records.store
            if isinstance(envelope.outputs, _RecordsPort)
            else envelope.outputs.report.store
        )
        if allowed_store_set is not None and store not in allowed_store_set:
            raise ContainerProtocolError(f'Result references unauthorized store "{store}".')
    elif isinstance(envelope.outputs, _ReceiptPort):
        target = envelope.outputs.receipt.target
        if allowed_target_set is not None and target not in allowed_target_set:
            raise ContainerProtocolError(f'Result references unauthorized target "{target}".')

    return outputs
