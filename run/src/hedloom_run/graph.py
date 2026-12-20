"""Worker execution helpers for the async ready-only controller.

Static dependency admission lives in controller.py; Dask executes ready recorded
work. The durable handle refuses replay before Exec is entered.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Mapping, Sequence

from hedloom_exec.errors import ExecutionFailure
from hedloom_exec.journal import TERMINAL_OUTCOMES
from hedloom_exec.durability import Durability, execute
from hedloom_exec.planned import PlannedInvocation
from hedloom_exec.transport import Transport

from hedloom_run.binding import select_transport
from hedloom_run.driver import InvocationOutcome, RunReport
from hedloom_run.site import PLACEMENT_RESOURCE

__all__ = ["nested_submission_context"]


_OCCUPANCY = threading.local()


@contextmanager
def _occupying(placement: str):
    previous = getattr(_OCCUPANCY, "placement", None)
    _OCCUPANCY.placement = placement
    try:
        yield
    finally:
        _OCCUPANCY.placement = previous


def nested_submission_context() -> bool:
    """Whether submission is being attempted from an executing body."""
    return getattr(_OCCUPANCY, "placement", None) is not None


@dataclass(frozen=True, slots=True)
class _RunConfig:
    """Where the durable record and the workspaces live, for one run."""

    records_dir: str
    work_dir: str | None = None
    outputs: Mapping[str, Mapping[str, Mapping[str, Any]]] | None = None
    priority: int = 0
    sources: Mapping[str, str] = field(default_factory=dict)
    """Declared sources available during controller preparation."""


def _outcome(
    item: PlannedInvocation,
    *,
    disposition: str,
    outcome: str,
    placement: str | None = None,
    error: str | None = None,
    **observation,
) -> InvocationOutcome:
    return InvocationOutcome(
        invocation_id=item.invocation_id,
        authored_key=item.authored_key,
        operation=item.operation,
        input_digest=item.input_digest,
        disposition=disposition,
        outcome=outcome,
        placement=placement,
        error=error,
        **observation,
    )


def _execute_recorded(handle, item, transport, config):
    """Select a bound invocation through the same Exec protocol for both kinds."""
    bundle = dict(item.bundle)
    if transport is not None:
        bundle["scheduling"] = {"priority": config.priority}
        bundle["_execution_handle"] = handle
    return execute(
        transport, bundle, durability=Durability.RECORDED,
        records_dir=config.records_dir, work_dir=config.work_dir,
        publish_selection=handle.publish_selection,
    )


def _run_one(handle, item, transport, config):
    """Run an already admitted, bound invocation on its selected transport."""
    try:
        with _occupying(_placement_of(item)):
            result = _execute_recorded(handle, item, transport, config)
    except ExecutionFailure as error:
        return _refused(item, error)
    return _result_outcome(item, result)


def _refused(item, error: ExecutionFailure):
    selection = error.selection
    return _outcome(
        item, disposition="refused", outcome="failed", placement=_placement_of(item),
        error=f"{type(error).__name__}: {error}", selection=selection,
        record=selection.record if selection else None,
        try_number=selection.try_number if selection else None,
        request_id=selection.request_id if selection else None,
        observation_errors=error.publication_errors,
    )


def _result_outcome(item, result, *, stop=None):
    """Separate the selected try from what this consumer could receive."""
    request = result.request
    detail = result.detail or {}
    disposition = "reused" if result.disposition == "completed" else result.disposition
    if request and request.status == "withdrawn" and not stop:
        stop = dict(scope="request", request_id=request.request_id, reason=detail["reason"])
    if stop:
        outcome, disposition = "cancelled", "withdrawn"
    elif result.delivery_error:
        outcome = "failed"
    else:
        outcome = result.outcome
    return _outcome(
        item, disposition=disposition, outcome=outcome, placement=_placement_of(item),
        try_outcome=result.outcome if result.outcome in TERMINAL_OUTCOMES else None,
        record=result.record, try_number=result.try_number, selection=result.selection,
        value=result.value if outcome == "succeeded" else None,
        artifacts=dict(result.artifacts) if outcome == "succeeded" else {},
        observation_errors=result.publication_errors, executed_inputs=result.executed_inputs,
        try_started_at=result.try_started_at, error=result.delivery_error or detail.get("error"),
        request_id=request.request_id if request else None, delivery_error=result.delivery_error,
        stop_cause=stop, block_reason=stop and stop["reason"],
    )


def _placement_of(item: PlannedInvocation) -> str | None:
    """Only automated invocations have an executor placement."""
    return item.policy["name"] if item.policy is not None else None


def _admission(item: PlannedInvocation) -> dict[str, float]:
    """Reserve one unit of the selected placement, including local work."""
    return {f"{PLACEMENT_RESOURCE}{_placement_of(item)}": 1}


def _require_shippable(transports: Mapping[str, Transport]) -> None:
    """Refuse a transport that cannot reach a worker, before anything runs.

    Dask serializes every task, so each transport is copied to the worker that
    runs the invocation. Left to Dask, a transport holding a lock, a socket, or
    a live client fails deep inside the protocol with a message about graph
    expressions, naming neither the placement nor the cause.
    """

    import cloudpickle

    for name, transport in transports.items():
        try:
            cloudpickle.dumps(transport)
        except Exception as error:  # deliberate: any failure to ship qualifies
            raise TypeError(
                f"the transport for placement {name!r} cannot be sent to a "
                f"worker ({type(error).__name__}: {error}). Dask copies a "
                "transport to the worker that runs the invocation, so it must "
                "be serializable; a transport that must stay a singleton needs "
                "to be built on the worker instead of passed to it."
            ) from error


def _task_key(item: PlannedInvocation) -> str:
    """A key an operator can recognise, and one Dask can learn from.

    The operation comes first because Dask groups tasks by everything before the
    first `-` and keeps a rolling average duration per group. Keyed by point,
    every task was its own group, nothing was ever learned, and every task fell
    back to a flat 500 ms estimate — the number the scheduler then used to decide
    which worker was least busy and what was worth stealing. Keyed by operation,
    the average becomes real after the first few points finish.

    The authored key stays, because the point of watching a sweep is still
    knowing which *point* is running. The digest suffix keeps it unique when the
    same key is planned twice.
    """

    name = item.authored_key or item.invocation_id
    return f"{item.operation}-{name}-{item.input_digest[:8]}"


def _blocked(item: PlannedInvocation, *, eligibility="eligible") -> InvocationOutcome:
    return _outcome(item, disposition="skipped", outcome="blocked",
                    eligibility=eligibility, block_reason="stopped before admission")


def _abnormal(item: PlannedInvocation, error: BaseException) -> InvocationOutcome:
    """Name a broken task in a partial report without swallowing its error."""
    return _outcome(
        item, disposition="refused", outcome="failed", placement=_placement_of(item),
        error=f"{type(error).__name__}: {error}",
    )


def _report(
    items: Sequence[PlannedInvocation], completed: Mapping[str, InvocationOutcome]
) -> RunReport:
    return RunReport(tuple(completed[item.invocation_id] for item in items))


def _run_handle(handle, item, transport, config):
    if not handle.enter():
        return _blocked(item)
    try:
        outcome = _run_one(handle, item, transport, config)
    except BaseException:
        # An entered handle cannot replay, even when the task has no result.
        # Keep the original exception if storage is also failing.
        try:
            handle.finish()
        except Exception:
            pass
        raise
    try:
        handle.finish()
    except Exception as error:
        outcome = replace(outcome, observation_errors=(
            *outcome.observation_errors, f'execution accounting failed: {error}'))
    return outcome


def _execution_contract(item, available, config):
    """Binding compatibility is stronger than declared computation equivalence."""
    import cloudpickle
    from hashlib import sha256
    from pathlib import Path
    if item.delegated:
        # Exec owns one request per finalized computation in a record store.
        return (str(Path(config.records_dir).resolve()), item.input_digest)
    _, transport = select_transport(item, available)
    binding = transport.execution_contract(item.operation) if hasattr(transport, 'execution_contract') else transport
    return sha256(cloudpickle.dumps((item.input_digest, binding, dict(item.policy),
        str(Path(config.records_dir).resolve()), str(Path(config.work_dir).resolve()) if config.work_dir else None,
        config.outputs))).digest()
