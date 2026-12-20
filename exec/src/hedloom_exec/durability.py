"""How much durability one invocation is worth.

Recording is a cost, and most invocations should not pay it. An ordinary
in-memory Python step that computes a number from two other numbers has nothing
worth reconstructing: if the caller dies, the step dies, and rerunning it is
cheaper than any record of it would have been.

Work that leaves the process is different. It can be expensive, it can be
observed by other people, and it can leave something behind that must be
cleaned up. That work earns a record.

The distinction is declared, never inferred from placement. An operation states
what it is; the runtime does not guess from where a call happened to land.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from enum import Enum
from typing import Any, Mapping, Callable
from uuid import uuid4

from hedloom_exec.attempt import (
    LaunchResult,
    Selection,
    _launch_or_attach_locked,
    _reconcile_locked,
)
from hedloom_exec.identity import attempt_identity
from hedloom_exec.errors import ExecutionFailure
from hedloom_exec.journal import AttemptJournal, AttemptState, TryState
from hedloom_exec.exchange import Request, exact, reconcile, reference, verify_snapshot
from hedloom_exec.reuse import input_digest
from hedloom_exec.transport import Transport

__all__ = ["Durability", "ExecutionResult", "execute", "observe_request"]


class Durability(Enum):
    """What an invocation leaves behind."""

    EPHEMERAL = "ephemeral"
    """Nothing is written. Suitable for in-process work that dies with its
    caller and is cheaper to rerun than to record."""

    RECORDED = "recorded"
    """A full attempt directory: append-only events and a published manifest.
    Required for work that leaves the process."""


def _artifacts_of(result: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    return {item["name"]: item for item in result.get("artifacts", [])}


def _bound_inputs(state: AttemptState, try_number: int) -> Mapping[str, Any] | None:
    return next(
        (event.data.get("inputs") for event in state.events
         if event.event == "inputs_bound" and event.data.get("try") == try_number),
        None,
    )


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    """The outcome of one invocation, whatever its durability.

    ``record`` and ``try_number`` name the execution this call actually
    selected — the try whose evidence was published or reused. They are the
    reference a caller pins, prunes around, or reads back, and they are stated
    here rather than inferred later by scanning for a name or resolving a
    mutable pointer. A call that selected no try leaves both ``None`` rather
    than inventing one; ephemeral work has neither.
    """

    outcome: str
    value: Any = None
    detail: Mapping[str, Any] | None = None
    durability: Durability = Durability.EPHEMERAL
    disposition: str | None = None
    journal: AttemptJournal | None = None
    artifacts: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    record: str | None = None
    try_number: int | None = None
    selection: Selection | None = None
    publication_errors: tuple[str, ...] = ()
    executed_inputs: Mapping[str, Any] | None = None
    try_started_at: str | None = None
    request: Request | None = None
    delivery_error: str | None = None

    def address(self, name: str) -> str | None:
        """Where one declared output landed, for a downstream invocation."""

        return self.artifacts.get(name, {}).get("address")


def _selected_result(journal: AttemptJournal, selection: Selection, attempt: TryState,
                    publication_errors=(), executed_inputs=None) -> ExecutionResult:
    """Project one exact try, independently of how its result was obtained."""
    if selection.record != journal.identity or selection.try_number != attempt.number:
        raise ValueError("execution result does not match the selected try")
    detail = dict((attempt.manifest or {}).get("result", {}))
    request = reference(journal.identity, attempt) if attempt.request else None
    delivery_error = None
    if request:
        executed_inputs = request.inputs
        if request.status == "resolved":
            delivery_error = verify_snapshot(request)
    return ExecutionResult(
        outcome=attempt.outcome or attempt.phase, value=detail.get("value"), detail=detail,
        durability=Durability.RECORDED, disposition=selection.disposition, journal=journal,
        artifacts=_artifacts_of(detail), record=journal.identity, try_number=attempt.number,
        selection=selection, publication_errors=publication_errors, executed_inputs=executed_inputs,
        try_started_at=attempt.started_at, request=request, delivery_error=delivery_error,
    )


def execute(
    transport: Transport | None,
    bundle: Mapping[str, Any],
    *,
    durability: Durability = Durability.EPHEMERAL,
    records_dir: str | None = None,
    work_dir: str | None = None,
    publish_selection: Callable[[Selection], None] | None = None,
) -> ExecutionResult:
    """Run one invocation at the declared durability level.

    ``EPHEMERAL`` touches no filesystem at all: no directory is created, no
    identity is required, and nothing survives the call. ``RECORDED`` runs the
    full attempt protocol and can complete from an existing manifest without
    rerunning the payload.

    Delegated work requires recorded durability and no transport. A pending
    result releases the claim immediately. Call :func:`observe_request` to
    reconcile the same selected request without starting a new try.

    The bundle is the whole request. Its declared computation digest selects
    the record, so there is nothing to pass about who is asking: two callers
    declaring the same work reach the same record, and the second finds the
    first's evidence instead of recomputing it. Reuse cannot be stale by
    construction, because a changed declaration lands on a different record.

    The returned :class:`ExecutionResult` names the record and the try it
    selected, which is the reference to use for anything that must talk about
    *this* execution afterwards. ``publish_selection`` writes the actual
    selection before blocking launch, then its workspace binding. Publication
    errors are retained in the result or handled failure without changing the
    computation; neither an invocation ID nor a consumer observer belongs here.
    """

    if durability is Durability.EPHEMERAL:
        if transport is None or (bundle.get("implementation") or {}).get("kind") == "delegated":
            raise ValueError("ephemeral work requires an automated transport")
        # A per-call key. A shared constant let two concurrent ephemeral calls
        # read each other's results back out of the transport.
        key = f"ephemeral-{uuid4().hex}"
        handle = transport.submit(key, bundle)
        observation = transport.poll(handle)
        detail = dict(observation.detail or {})
        forget = getattr(transport, "forget", None)
        if forget is not None:
            forget(key)
        return ExecutionResult(
            outcome=observation.state,
            value=detail.get("value"),
            detail=detail,
            durability=durability,
        )

    if records_dir is None:
        raise ValueError("recorded execution requires records_dir")

    identity = attempt_identity(computation_digest=input_digest(bundle)).rendered
    journal = AttemptJournal(records_dir, identity)

    # Selection and reconciliation are one claimed operation. Releasing the
    # claim between them could let another caller advance a failed record and
    # redirect this result to its successor try.
    launched = None
    try:
        with journal.claim():
            declared_outputs = bundle.get("outputs")
            launched: LaunchResult = _launch_or_attach_locked(
                journal,
                transport,
                bundle,
                work_dir=work_dir,
                publish_selection=publish_selection,
            )
            state = launched.state
            if transport is not None and launched.disposition != "completed":
                state = _reconcile_locked(journal, transport, bundle_outputs=declared_outputs)
        # Reused file verification may be expensive. The exact selected
        # snapshot is fixed, so further filesystem reads need no claim.
        number = launched.selection.try_number
        return _selected_result(journal, launched.selection, state.try_at(number),
                                launched.publication_errors, _bound_inputs(state, number))
    except ExecutionFailure as error:
        if launched is not None:
            error.selection = launched.selection
            error.publication_errors = launched.publication_errors
        raise


def observe_request(selected: ExecutionResult) -> ExecutionResult:
    """Check one pending request once, preserving its original selection."""
    if selected.request is None or selected.request.status != "pending":
        raise ValueError("observation requires a pending delegated request")
    current = reconcile(selected.journal, selected.request)
    if current.status == "pending":
        return replace(selected, request=current)
    return _selected_result(selected.journal, selected.selection, exact(selected.journal, current),
                            selected.publication_errors)
