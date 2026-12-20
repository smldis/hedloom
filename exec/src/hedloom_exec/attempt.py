"""The record/try protocol: claim, attach, reconcile, or refuse to guess.

This module encodes the ownership hypothesis under test. The durable journal
owns record identity; the transport owns try delivery; the substrate owns external
state after acceptance. No live object is treated as the authority for any of
them.

``launch_or_attach`` must resolve to exactly one of three dispositions, or fail
loudly. The failure is not a defect: an unrecoverable attempt is a real
property of a substrate that cannot answer questions about its own accepted
work, and reporting it beats acting blindly.

Under the current owner-bound lifetime decision, work is not meant to survive
its caller, so the ``attached`` disposition and ``UnrecoverableAttempt`` are
reachable only for a transport whose substrate keeps work after the submitter
dies. Nothing here does today. They are retained because the distinction they
encode — accepted, refused, or indeterminate — is exactly what an orphan-reaping
path needs in order to know whether there is anything to kill.
"""

from __future__ import annotations

from dataclasses import dataclass
from getpass import getuser
from pathlib import Path
from typing import Any, Mapping, Callable
from uuid import uuid4
import warnings

from hedloom_exec.artifacts import (
    MissingOutput,
    _owned_workspace_marker,
    artifact_accessible,
    capture_outputs,
    OutputDeclarationError,
    workspace_for,
    workspace_path,
    write_diagnostics,
)
from hedloom_exec.errors import AttemptError, ExecutionFailure
from hedloom_exec.identity import try_name
from hedloom_exec.journal import AttemptJournal, AttemptState, JournalError, TryState, _fsync_directory
from hedloom_exec.reuse import input_digest
from hedloom_exec.transport import Observation, SubmissionRefused, Transport, substrate_of

__all__ = [
    "AttemptCancelled",
    "AttemptError",
    "StaleIdentity",
    "LaunchResult",
    "Selection",
    "REUSABLE_OUTCOMES",
    "ReconciliationError",
    "UnrecoverableAttempt",
    "accept_for_reuse",
    "is_reusable",
    "launch_or_attach",
    "reconcile",
    "request_cancel",
]

REUSABLE_OUTCOMES = frozenset({"succeeded"})
"""Outcomes a later run may return instead of doing the work again.

Only success. A failure may have been the work's own verdict — a design that
does not converge — or something incidental to it: an out-of-memory kill, a
preempted node, a full filesystem. The record cannot tell those apart, and
guessing in either direction is worse than not guessing. Caching an infrastructure
failure would poison an invocation permanently; discarding a real negative
result would waste the run that produced it.

So a failed try is kept, not reused: rerunning is the default, the earlier try
stays on disk for inspection, and an operator who has looked at it can
mark it reusable with `accept_for_reuse`.
"""


class UnrecoverableAttempt(AttemptError):
    """Durable intent exists and the substrate cannot say whether it accepted.

    Raised only when discovery is non-authoritative. Resubmitting here could
    duplicate externally scheduled work; abandoning could lose it. Neither is
    the caller's choice to make silently.
    """


class ReconciliationError(AttemptError):
    """The durable record and the observed substrate state disagree."""


class AttemptCancelled(AttemptError):
    """Cancellation was recorded for this try; it must not be launched.

    Recorded intent outlives the process that recorded it. Submitting anyway
    would start work an operator has already stopped.
    """


class StaleIdentity(AttemptError):
    """The stored result under this identity came from different inputs.

    Only reachable when a caller supplies an identity by hand. A derived
    identity cannot produce this, because different inputs land elsewhere.
    """


def is_reusable(
    state: AttemptState | TryState, manifest: Mapping[str, Any] | None
) -> bool:
    """Whether a published result may stand in for running the work again."""

    if manifest is None:
        return False
    selected: TryState | None
    if isinstance(state, AttemptState):
        number = manifest.get("try")
        if number != state.reuse_try:
            return False
        selected = next((item for item in state.tries if item.number == number), None)
    else:
        selected = state
    return (
        selected is not None
        and selected.number == manifest.get("try")
        and selected.is_terminal
        and not selected.reuse_withdrawn
        and (selected.reuse_accepted or selected.outcome in REUSABLE_OUTCOMES)
    )


def _require_accessible_artifacts(manifest: Mapping[str, Any]) -> None:
    artifacts = manifest["result"].get("artifacts", ())
    if not isinstance(artifacts, (list, tuple)):
        raise ReconciliationError("the reuse manifest has invalid artifact evidence")
    for artifact in artifacts:
        if not isinstance(artifact, Mapping):
            raise ReconciliationError("the reuse manifest has invalid artifact evidence")
        kind = artifact.get("kind")
        address = artifact.get("address")
        if kind in ("file", "directory") and (not isinstance(address, str) or not address):
            raise ReconciliationError(
                f"the reuse manifest has no address for output {artifact.get('name')!r}"
            )
        try:
            accessible = artifact_accessible(artifact)
        except OSError as error:
            raise ReconciliationError(
                f"could not verify access to output {artifact.get('name')!r}: {error}"
            ) from error
        if not accessible:
            description = (
                "borrowed output" if artifact.get("ownership") == "borrowed" else "output"
            )
            raise ReconciliationError(
                f"{description} {artifact.get('name')!r} is no longer accessible at "
                f"{address!r}. Reconcile or withdraw reuse for "
                f"try {manifest['try']} before rerunning."
            )


def accept_for_reuse(
    journal: AttemptJournal, *, reason: str, try_number: int | None = None,
    actor: str | None = None,
) -> AttemptState:
    """Promote inspected terminal evidence, choosing the current try by default.

    The escape hatch for a failure worth preserving — a known-bad point being
    debugged, or a negative result that should not be recomputed on every run.
    It is durable and attributable rather than a flag on a command line.
    """

    if not isinstance(reason, str) or not reason.strip():
        raise AttemptError("reuse acceptance requires a reason")
    actor = getuser() if actor is None else actor
    if not isinstance(actor, str) or not actor.strip():
        raise AttemptError("reuse acceptance requires an actor")

    with journal.claim():
        state = journal.fold()
        selected = state.current if try_number is None else state.try_at(try_number)
        if selected is None or selected.manifest is None:
            raise AttemptError(
                f"attempt {journal.identity} has no terminal try to accept"
            )
        try_number = selected.number
        if selected.request and selected.outcome != "succeeded":
            raise AttemptError("a withdrawn request has no result to accept")
        current = state.current
        if current is not None and not current.is_terminal:
            raise AttemptError(
                f"attempt {journal.identity} cannot accept try {try_number} "
                f"while try {current.number} is {current.phase}"
            )
        if selected.workspace_removed or selected.workspace_removal_pending is not None:
            raise AttemptError(
                f"attempt {journal.identity} try {try_number} has recorded workspace removal"
            )
        if selected.reuse_withdrawn:
            raise AttemptError(
                f"attempt {journal.identity} try {try_number} was withdrawn from reuse"
            )
        published = selected.manifest
        _require_accessible_artifacts(published)
        journal.append(
            "reuse_accepted",
            **{
                "try": try_number,
                "reason": reason,
                "actor": actor,
                "outcome": published["outcome"],
            },
        )
        return journal.fold()


@dataclass(frozen=True, slots=True)
class LaunchResult:
    """What ``launch_or_attach`` resolved to, and the state it left behind."""

    disposition: str
    state: AttemptState
    manifest: Mapping[str, Any] | None = None
    selection: Selection | None = None
    publication_errors: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class Selection:
    """An actually selected try; workspace knowledge arrives separately."""
    record: str
    try_number: int
    disposition: str
    workspace_known: bool = False
    workspace: str | None = None


def launch_or_attach(
    journal: AttemptJournal,
    transport: Transport | None,
    bundle: Mapping[str, Any],
    *,
    work_dir: str | Path | None = None,
    publish_selection: Callable[[Selection], None] | None = None,
) -> LaunchResult:
    """Resolve the current record try to one of three durable dispositions.

    ``completed`` — a manifest is already visible; the payload does not rerun.
    ``attached`` — the substrate already holds this attempt; no new submission.
    ``claimed``  — nothing was accepted before; this call submits it once.
    """

    with journal.claim():
        return _launch_or_attach_locked(
            journal, transport, bundle, work_dir=work_dir, publish_selection=publish_selection
        )


def _launch_or_attach_locked(
    journal: AttemptJournal,
    transport: Transport | None,
    bundle: Mapping[str, Any],
    *,
    work_dir: str | Path | None = None,
    publish_selection: Callable[[Selection], None] | None = None,
) -> LaunchResult:
    selection = None
    publication_errors = []

    def select(number, disposition, *, bound=False, prepared=None):
        nonlocal selection
        # Selection is protocol state. Publishing it cannot decide or erase it.
        selection = Selection(journal.identity, number, disposition,
                              bound, (prepared or {}).get("workdir"))
        if publish_selection is not None:
            try:
                publish_selection(selection)
            except Exception as error:
                publication_errors.append(f"{type(error).__name__}: {error}")
                try:
                    warnings.warn(f"selection publication failed: {error}", RuntimeWarning)
                except Exception:
                    pass

    def result(disposition, state, manifest=None):
        return LaunchResult(disposition, state, manifest, selection,
                            tuple(publication_errors))

    def existing(number, disposition):
        select(number, disposition)
        chosen = next(item for item in journal.fold().tries if item.number == number)
        # Reuse/attachment must retain the established workspace, even when
        # this caller supplies a different work_dir. No receipt means
        # workspace knowledge remains incomplete rather than guessed.
        if chosen.handle is not None and "workdir" in chosen.handle:
            select(number, disposition, bound=True, prepared=chosen.handle)

    try:
        state = journal.fold()
        _require_matching_inputs(journal, state, bundle)
        from hedloom_exec.planned import DELEGATED_IMPLEMENTATION
        delegated = bundle.get("implementation") == DELEGATED_IMPLEMENTATION
        if delegated != (transport is None):
            raise ReconciliationError("delegated operations require the request exchange")
        if delegated and journal.layout < 7:
            raise ReconciliationError("delegated operations require journal layout 7")

        current = state.current
        active = current is not None and not current.is_terminal
        reusable = None if active and current.phase != "unsubmitted" else state.reuse_manifest
        if reusable is not None:
            if not is_reusable(state, reusable):
                raise ReconciliationError(
                    f"attempt {journal.identity} has an ineligible reuse candidate"
                )
            number = reusable["try"]
            existing(number, "completed")
            if not delegated:
                _require_accessible_artifacts(reusable)
            return result("completed", state, reusable)

        if active:
            if current.cancel_requested:
                raise AttemptCancelled(
                    f"attempt {journal.identity} try {current.number} has a recorded "
                    f"cancellation ({current.cancel_reason!r}) and will not be launched"
                )
            elif current.phase == "pending" and delegated:
                from hedloom_exec.exchange import ensure_published
                ensure_published(current)
                existing(current.number, "attached")
                return result("attached", state)
            elif current.phase == "submitted":
                existing(current.number, "attached")
                return result("attached", state)
            elif current.phase == "intended":
                intent = next(
                    (
                        event.data for event in reversed(state.events)
                        if event.event == "submit_intent" and event.data["try"] == current.number
                    ),
                    {},
                )
                recorded_scope = intent.get("transport"), intent.get("substrate")
                available_scope = transport.name, substrate_of(transport)
                if recorded_scope != available_scope:
                    raise UnrecoverableAttempt(
                        f"attempt {journal.identity} try {current.number} recorded "
                        f"submission intent for transport and substrate {recorded_scope!r}. "
                        f"Recovery requires that scope, but found {available_scope!r}."
                    )
                job_name = try_name(journal.identity, current.number)
                handle = transport.discover(job_name)
                if handle is not None:
                    journal.append(
                        "submit_receipt",
                        **{
                            "try": current.number,
                            "handle": dict(handle),
                            "recovered": True,
                        },
                    )
                    existing(current.number, "attached")
                    return result("attached", journal.fold())
                if not transport.discovery_is_authoritative:
                    raise UnrecoverableAttempt(
                        f"attempt {journal.identity} try {current.number} recorded "
                        f"submission intent to transport {transport.name!r}, which "
                        "cannot authoritatively confirm or deny acceptance; "
                        "recoverable execution is unsupported here"
                    )
                journal.append(
                    "submit_lost",
                    **{
                        "try": current.number,
                        "transport": transport.name,
                        "substrate": substrate_of(transport),
                    },
                )

        number = journal.begin_try()
        select(number, "claimed")
        state = journal.fold()
        job_name = try_name(journal.identity, number)

        if not any(event.event == "created" for event in state.events):
            journal.append(
                "created",
                **{
                    "try": number,
                    "operation": bundle.get("operation"),
                    "input_digest": input_digest(bundle),
                },
            )

        if delegated:
            from hedloom_exec.exchange import reserve
            reserve(journal, number, bundle, work_dir or journal.root)
            existing(number, "claimed")
            return result("claimed", journal.fold())

        previous_workspace = next(
            (
                event.data.get("workspace") for event in reversed(state.events)
                if event.event == "submit_intent" and event.data["try"] == number
            ),
            None,
        )
        submitted_bundle, workspace_evidence = _bundle_for_try(
            journal,
            bundle,
            number,
            work_dir=work_dir,
            previous_workspace=previous_workspace,
        )

        select(number, "claimed", bound=True, prepared=submitted_bundle)

        placement = bundle.get("placement")
        if placement:
            journal.append("placement", **{"try": number, **placement})

        journal.append("inputs_bound", **{"try": number, "inputs": bundle.get("input_evidence", {})})

        journal.append(
            "submit_intent",
            **{
                "try": number,
                "transport": transport.name,
                "substrate": substrate_of(transport),
                "workspace": workspace_evidence,
            },
        )
        try:
            handle = transport.submit(job_name, submitted_bundle)
        except SubmissionRefused as error:
            journal.append(
                "submit_refused",
                **{"try": number, "error": f"{type(error).__name__}: {error}"},
            )
            raise
        except Exception as error:
            journal.append(
                "submit_indeterminate",
                **{"try": number, "error": f"{type(error).__name__}: {error}"},
            )
            raise
        journal.append("submit_receipt", **{"try": number, "handle": dict(handle)})
        return result("claimed", journal.fold())
    except JournalError as error:
        raise ReconciliationError(str(error)) from error
    except ExecutionFailure as error:
        error.selection = selection
        error.publication_errors = tuple(publication_errors)
        raise


def _bundle_for_try(
    journal: AttemptJournal,
    bundle: Mapping[str, Any],
    number: int,
    *,
    work_dir: str | Path | None,
    previous_workspace: Mapping[str, str] | None,
) -> tuple[Mapping[str, Any], Mapping[str, str] | None]:
    """Bind one try's workspace, so declared outputs have somewhere to land.

    The workspace is named by the try, and that name is the only stable
    reference to it. There is no derived per-requester view: a record belongs
    to a computation rather than to a study, so a name-shaped alias could only
    have pointed one requester's spelling at another's work.
    """

    prepared: Mapping[str, Any] = {**bundle, "try": number}
    if not bundle.get("outputs") and work_dir is None:
        return prepared, None
    root = work_dir or journal.root
    name = try_name(journal.identity, number)
    workdir = workspace_path(root, name)
    address = str(workdir.absolute())
    try:
        workspace_for(root, name)
    except FileExistsError as error:
        if _owned_workspace_marker(workdir, previous_workspace) is not None:
            return {**prepared, "workdir": str(workdir)}, previous_workspace
        raise ReconciliationError(
            f"workspace {address!r} already exists without ownership evidence "
            f"for record {journal.identity} try {number}. "
            "Use a separate work_dir or reconcile the existing workspace before retrying."
        ) from error

    owner = uuid4().hex
    (workdir / f".hedloom-workspace-{owner}").touch(exist_ok=False)
    _fsync_directory(workdir)
    _fsync_directory(workdir.parent)
    evidence = {"path": address, "owner": owner}
    return {**prepared, "workdir": str(workdir)}, evidence


def _require_matching_inputs(
    journal: AttemptJournal,
    state: AttemptState,
    bundle: Mapping[str, Any],
) -> None:
    """Refuse to reuse a record that was created from different inputs.

    The guard lives here, where identity meets the journal, rather than only in
    `execute`. Both entry points pass through this function, so a hand-supplied
    identity cannot route around it.
    """

    created = next(
        (event for event in state.events if event.event == "created"), None
    )
    if created is None:
        return
    recorded = created.data.get("input_digest")
    if recorded is None or not bundle:
        return
    current = input_digest(bundle)
    if recorded != current:
        raise StaleIdentity(
            f"attempt {journal.identity} was created from inputs {recorded} "
            f"but this bundle digests to {current}. A record is selected by "
            f"the declared computation, so a changed declaration must be given "
            f"its own record rather than written into this one."
        )


def request_cancel(
    journal: AttemptJournal, transport: Transport, *, reason: str
) -> AttemptState:
    """Record cancellation intent durably, then ask the substrate to stop.

    Intent is recorded first and unconditionally. A lost acknowledgement cannot
    establish whether the substrate acted, so cancellation is an intent to be
    reconciled later, never a fact established by this call returning.
    """

    with journal.claim():
        state = journal.fold()
        current = state.current
        if current is None:
            raise AttemptError(f"attempt {journal.identity} has no try to cancel")
        if current.request:
            raise AttemptError("withdraw a delegated request by its exact request ID")
        journal.append(
            "cancel_requested", **{"try": current.number, "reason": reason}
        )
        state = journal.fold()
        if state.phase == "submitted" and state.handle is not None:
            transport.cancel(state.handle)
        return journal.fold()


def reconcile(
    journal: AttemptJournal,
    transport: Transport,
    *,
    bundle_outputs: Mapping[str, Mapping[str, Any]] | None = None,
) -> AttemptState:
    """Observe the substrate and publish a terminal manifest when one is due.

    Success requires an acceptable external state and a committed terminal
    event. A disagreement between the record and the substrate is
    published as ``unreconciled`` rather than normalized into either outcome.
    """

    with journal.claim():
        return _reconcile_locked(
            journal, transport, bundle_outputs=bundle_outputs
        )


def _reconcile_locked(
    journal: AttemptJournal,
    transport: Transport,
    *,
    bundle_outputs: Mapping[str, Mapping[str, Any]] | None = None,
) -> AttemptState:
    state = journal.fold()
    current = state.current
    if current is None:
        raise ReconciliationError(
            f"attempt {journal.identity} has no allocated try to reconcile"
        )
    if current.is_terminal:
        return state

    if state.phase != "submitted" or state.handle is None:
        raise ReconciliationError(
            f"attempt {journal.identity} cannot be reconciled from phase "
            f"{state.phase!r}"
        )

    observation: Observation = transport.poll(state.handle)
    journal.append(
        "observed",
        **{
            "try": current.number,
            "state": observation.state,
            "detail": dict(observation.detail or {}),
        },
    )

    if not observation.is_terminal:
        if observation.state == "absent":
            journal.publish_terminal(
                try_number=current.number,
                outcome="unreconciled",
                manifest={
                    "reason": "substrate reports no such accepted work",
                    "handle": dict(state.handle),
                },
            )
            return journal.fold()
        return journal.fold()

    outcome = observation.state
    if state.cancel_requested and outcome == "succeeded":
        # Cancellation was requested and the work finished anyway. That is a
        # real, reportable disagreement rather than a plain success.
        journal.publish_terminal(
            try_number=current.number,
            outcome="unreconciled",
            manifest={
                "reason": "cancellation was requested but the work succeeded",
                "cancel_reason": state.cancel_reason,
                "observed": dict(observation.detail or {}),
            },
        )
        return journal.fold()

    detail = dict(observation.detail or {})
    location = state.handle.get("workdir")
    workdir = Path(location) if location else None
    try:
        write_diagnostics(
            workdir, detail.get("stdout", ""), detail.get("stderr", "")
        )
    except OSError as error:
        # Diagnostics are evidence, but failure to write them must not erase a
        # completed substrate outcome or prevent terminal publication.
        detail["diagnostics_error"] = f"{type(error).__name__}: {error}"

    if outcome == "succeeded":
        try:
            produced = capture_outputs(
                bundle_outputs,
                workdir=workdir,
                stdout=detail.get("stdout", ""),
                stderr=detail.get("stderr", ""),
                value=detail.get("value"),
                producer_digest=next((event.data.get("input_digest") for event in state.events if event.event == "created"), None),
            )
        except (MissingOutput, OutputDeclarationError, OSError) as error:
            # The work reported success but did not produce what it promised.
            # That is a failed invocation, not a successful one with a gap.
            journal.publish_terminal(
                try_number=current.number,
                outcome="failed",
                manifest={**detail, "error": str(error)},
            )
            return journal.fold()
        if produced:
            detail["artifacts"] = [item.as_data() for item in produced]

    if state.placement:
        detail["placement"] = {
            **state.placement,
            "observed": {
                "transport": state.transport,
                "handle": {
                    key: value
                    for key, value in (state.handle or {}).items()
                    # `settings` is what the substrate was actually asked for,
                    # which only exists once a transport has resolved the
                    # request; it is evidence, not the plan's declaration.
                    if key in ("job_id", "identity", "settings", "transport", "workdir")
                },
            },
        }

    journal.publish_terminal(
        try_number=current.number, outcome=outcome, manifest=detail
    )
    return journal.fold()
