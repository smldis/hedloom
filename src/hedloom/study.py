"""A study: one object that can show you its Plan and then run it.

The two halves of this system were always joined by hand. An author wrote a
Plan; someone else wrote a binding supplying implementations, commands, output
paths, transports and roots; a third caller walked the result. Each seam was a
place where the study could mean something different from what was authored.

`Runtime.submit()` joins them. It is deliberately not a new capability: it materializes
the same Plan, binds the same operations, and calls the same kernel. What it
removes is the opportunity to bind them inconsistently.

The invariant:

    No authored body runs before acceptance, and what runs is what the Plan showed.

`study.plan` is complete and inspectable before submission — the manifesto's
requirement to materialize jobs before spending compute — and the
operations that run are the ones the Plan names, because both come from the
same declaration rather than from two files that must agree. Creating a Runtime
can start the Site's configured execution resources before the first submission.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping as MappingABC
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Thread
from typing import Any, Callable, Mapping
import warnings
import sys
from hedloom.history import HistoryPersistence
from hedloom.preview import StudyPreview, preview_study

from hedloom_exec.artifacts import artifact_accessible
from hedloom_exec.prune import RetentionPolicy, survey
from hedloom_exec.transport import Transport, TransportError
from hedloom_exec.watch import AttemptStatus, LSFStatusReader, live_attempts, observe
from hedloom_run.binding import output_value
from hedloom_run.driver import InvocationOutcome, RunReport
from hedloom_run.site import Site


__all__ = [
    "OutputUnavailable",
    "Study",
    "StudyOutput",
    "RunResult",
    "start_watcher",
]

_WATCH_INTERVAL_SECONDS = 10.0
_WATCH_JOIN_SECONDS = 1.0
_WATCH_THREAD_NAME = "hedloom-watch"


class OutputUnavailable(RuntimeError):
    """A requested export is missing or inaccessible."""


@dataclass(frozen=True, slots=True)
class StudyOutput:
    """One output the Plan exported, with the outcome that produced it.

    The reference and the outcome are kept rather than resolved away, so a
    caller can ask which invocation an output came from, whether it was reused,
    and why it is missing, without guessing an authored key.
    """

    name: str
    reference: Mapping[str, Any]
    outcome: InvocationOutcome | None

    @property
    def invocation_id(self) -> str | None:
        """The invocation the Plan says produces this output."""

        return self.reference.get("invocation_id")

    @property
    def output_name(self) -> str | None:
        """Which of that invocation's declared outputs this export names."""

        return self.reference.get("output_name")

    @property
    def authored_key(self) -> str | None:
        """The producer, addressed the way the study was authored."""

        return self.outcome.authored_key if self.outcome is not None else None

    @property
    def available(self) -> bool:
        """Whether the producing invocation succeeded in this run."""

        return self.outcome is not None and self.outcome.outcome == "succeeded"

    @property
    def accessible(self) -> bool:
        """Whether the recorded value/path is accessible now; no revision verification."""
        return self.available and artifact_accessible(self.artifact)

    @property
    def value(self) -> Any:
        """What this exported output port resolved to.

        A file or directory output resolves to its recorded address rather than
        its bytes: the artifact is the result, and reading it is the caller's
        decision. This is the same resolution a downstream input receives,
        because it is the same rule, shared with the controller in
        ``hedloom_run.binding``.
        """

        outcome = self._produced()
        return output_value(outcome.artifacts, outcome.value, self.output_name)

    @property
    def path(self) -> Path:
        """Return the recorded path of an accessible file or directory export."""

        artifact = self.artifact
        if artifact is None:
            raise OutputUnavailable(f"output {self.name!r} has no recorded artifact")
        if artifact.get("kind") not in {"file", "directory"}:
            raise TypeError(f"output {self.name!r} is not a file or directory; use .value")
        address = artifact.get("address")
        if address is None:
            raise OutputUnavailable(f"output {self.name!r} has no recorded path")
        try:
            accessible = artifact_accessible(artifact)
        except OSError as error:
            raise OutputUnavailable(f"cannot access output {self.name!r}: {error}") from error
        if not accessible:
            raise OutputUnavailable(f"output {self.name!r} is no longer accessible at {address}")
        return Path(address)

    @property
    def artifact(self) -> Mapping[str, Any] | None:
        """The recorded artifact for this port, or ``None`` if it has none.

        A file or directory output records its address, size and modification
        time. An output whose operation declared nothing about where it lands
        records nothing, and its result is the returned value.
        """

        return self._produced().artifacts.get(self.output_name)

    def _produced(self) -> InvocationOutcome:
        """The outcome that produced this output, or refuse to invent one."""

        if self.reference.get("type") != "output":
            raise OutputUnavailable(
                f"output {self.name!r} is not produced by an invocation: the "
                f"Plan exports a reference of type "
                f"{self.reference.get('type')!r}, which this façade does not "
                "resolve to a result"
            )
        if self.outcome is None:
            raise OutputUnavailable(
                f"output {self.name!r} names invocation "
                f"{self.invocation_id!r}, which this run did not report"
            )
        if self.outcome.delivery_error:
            raise OutputUnavailable(self.outcome.delivery_error)
        if self.outcome.outcome != "succeeded":
            where = self.outcome.authored_key or self.outcome.invocation_id
            detail = f": {self.outcome.error}" if self.outcome.error else ""
            raise OutputUnavailable(
                f"output {self.name!r} was not produced: {where} "
                f"{self.outcome.outcome}{detail}"
            )
        return self.outcome


class StudyOutputs(MappingABC):
    """Exported outputs under the names the author gave them, and nothing else."""

    __slots__ = ("_entries",)

    def __init__(self, entries: Mapping[str, StudyOutput]) -> None:
        self._entries = dict(entries)

    def __getitem__(self, name: str) -> StudyOutput:
        try:
            return self._entries[name]
        except KeyError:
            exported = ", ".join(self._entries) or "none"
            raise KeyError(
                f"this study exports no output named {name!r}; "
                f"exports: {exported}"
            ) from None

    def __iter__(self) -> Iterator[str]:
        return iter(self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def __repr__(self) -> str:  # pragma: no cover - diagnostics
        return f"StudyOutputs({sorted(self._entries)})"


@dataclass(frozen=True, slots=True)
class RunResult:
    """What a run produced, addressable under ``study_name`` as authored.

    Outcomes and exported outputs are evidence. Whether an evaluation passed is
    the value it returned; whether the engineering conclusion is accepted is
    neither of those, and nothing here decides it.
    """

    report: RunReport
    document: Mapping[str, Any]
    study_name: str
    run_id: str | None
    history: HistoryPersistence
    state: str = "SUCCEEDED"
    error: str | None = None

    def __getitem__(self, authored_key: str) -> InvocationOutcome:
        from hedloom.addresses import invocation_addresses, resolve_invocation
        identifier = resolve_invocation(invocation_addresses(self.document), authored_key)
        for outcome in self.report.outcomes:
            if outcome.invocation_id == identifier:
                return outcome
        raise KeyError(f"invocation {authored_key!r} has no reported outcome")

    @property
    def outputs(self) -> Mapping[str, StudyOutput]:
        """What this study exported, under the names the author gave them.

        The author decides what a study produces, so neither report order nor
        completion order appears here: appending an unrelated invocation
        changes nothing about what the outputs mean. A Plan exporting nothing
        has an empty mapping, and one exporting several keeps them several —
        there is no unwrapping to a single value and no preferred entry.
        """

        by_invocation = {
            outcome.invocation_id: outcome for outcome in self.report.outcomes
        }
        return StudyOutputs(
            {
                exported["name"]: StudyOutput(
                    name=exported["name"],
                    reference=dict(exported.get("reference") or {}),
                    outcome=by_invocation.get(
                        (exported.get("reference") or {}).get("invocation_id")
                    ),
                )
                for exported in self.document.get("outputs", [])
            }
        )

    @property
    def value(self) -> Any:
        """Resolve the sole exported output while it is accessible.

        Raises ValueError if the Plan exports zero or multiple outputs, and
        OutputUnavailable if the sole output was not produced or is inaccessible.
        """

        outputs = self.outputs
        if len(outputs) != 1:
            raise ValueError(
                f"result.value requires exactly one exported output (found "
                f"{len(outputs)}). Inspect result.outputs for the named exports."
            )

        output = next(iter(outputs.values()))
        hint = f"Inspect result.outputs[{output.name!r}] for details."
        try:
            value = output.value
            accessible = output.accessible
        except (OutputUnavailable, KeyError, OSError) as exc:
            raise OutputUnavailable(f"{exc}. {hint}") from exc
        if not accessible:
            raise OutputUnavailable(
                f"output {output.name!r} is no longer accessible. {hint}"
            )
        return value

    @property
    def succeeded(self) -> bool:
        """Whether every invocation succeeded. It judges no returned value."""

        return self.state == "SUCCEEDED" and self.report.succeeded

    @property
    def failures(self) -> tuple[InvocationOutcome, ...]:
        """Reported failed invocations in report order."""

        return tuple(item for item in self.report.outcomes if item.outcome == "failed")

    @property
    def reused(self) -> tuple[InvocationOutcome, ...]:
        """Reported reused invocations in report order."""

        return self.report.reused

    def explain(self, authored_key: str) -> str:
        """Describe an invocation's reported disposition and evidence."""

        item = self[authored_key]
        lines = [
            f"Invocation {authored_key!r} was reported as {item.outcome} ({item.disposition})."
        ]
        if item.try_outcome and item.try_outcome != item.outcome:
            lines.append(f"The selected try {item.try_outcome}.")
        if item.request_id:
            lines.append(f"Delegated request {item.request_id}.")
        if item.placement is not None:
            lines.append(f"Placement {item.placement!r}.")
        if item.record is not None and item.try_number is not None:
            lines.append(f"Record {item.record}, try {item.try_number}.")
        else:
            lines.append("No attempt selection was reported.")
        if item.error:
            lines.append(f"Recorded error — {item.error}")
        if item.block_reason:
            lines.append(f"Recorded block reason — {item.block_reason}")
        lines.extend(f"Observation error — {error}" for error in item.observation_errors)
        return "\n".join(lines)

    def summary(self) -> str:
        return self.report.summary()


class Study:
    """A named execution envelope for a Plan and its implementations.

    This is the executable part of a wider inquiry, whose intent,
    interpretation, and decisions are not owned by this object.
    """

    def __init__(
        self,
        plan: Any,
        implementations: Mapping[str, Callable[..., Any]],
        *,
        name: str,
    ):
        self.plan = plan
        self.implementations = dict(implementations)
        self.name = name

    @property
    def document(self) -> Mapping[str, Any]:
        return self.plan.to_data()

    def preview(self, site: Site | None = None) -> StudyPreview:
        """Inspect existing reuse evidence without submitting or writing."""
        return preview_study(self, Site.local() if site is None else site)

    def summary(self) -> str:
        """What will run, before anything is spent."""

        document = self.document
        invocations = sorted(
            document.get("invocations", []),
            key=lambda item: item.get("authored_key") or item["id"],
        )
        lines = [
            f"study {self.name}\n"
            f"plan schema {document.get('schema_version')}: "
            f"{len(invocations)} invocations, "
            f"{len(document.get('sources', []))} sources"
        ]
        # Widths follow the study rather than a guess: an authored key that
        # overran a fixed column used to run into the operation name, which is
        # unreadable exactly when a study is large enough to need reading.
        keys = [item.get("authored_key") or item["id"] for item in invocations]
        key_width = max((len(item) for item in keys), default=0) + 2
        name_width = (
            max(
                (len(item["operation"]["name"]) for item in invocations),
                default=0,
            )
            + 2
        )
        names = {item["id"]: key for item, key in zip(invocations, keys)}
        external = {op["identity"]["name"] for op in document["operations"]
                    if (op.get("implementation") or {}).get("kind") == "delegated"}
        for invocation, key in zip(invocations, keys):
            placement = (invocation["policy"]["name"] if invocation["policy"] is not None
                         else "delegated (external submission)")
            if external:
                dependencies = [names[ref["invocation_id"]] for binding in invocation["inputs"]
                                for ref in binding.get("references", [binding.get("reference")])
                                if ref and ref["type"] == "output"]
                if dependencies:
                    placement += " after " + ", ".join(dict.fromkeys(dependencies))
            lines.append(
                f"  {key:<{key_width}}"
                f"{invocation['operation']['name']:<{name_width}}{placement}"
            )
        return "\n".join(lines)


def _apply_automatic_retention(site: Site, report: RunReport) -> None:
    """Apply only the bounded rules the site names; never change a run result."""

    automatic = site.retention.get("automatic") or {}
    names = tuple(automatic.get("after_run") or ())
    if not names:
        return
    try:
        if site.work_dir is None:
            raise ValueError(
                "automatic retention needs [study] work_dir as well as records_dir"
            )
        declared = RetentionPolicy.from_toml(site.retention)
        declared.require_ungated_apply_supported()
        selected = tuple(rule for rule in declared.rules if rule.name in names)
        # Site construction validates names. Keep this check here because a
        # Site built around a mutable mapping must still refuse lost authority.
        missing = sorted(set(names) - {rule.name for rule in selected})
        if missing:
            raise ValueError(
                "automatic retention names unknown rule(s): " + ", ".join(missing)
            )
        policy = RetentionPolicy(selected, floor=declared.floor)
        exclude = frozenset(
            (item.record, item.try_number) for item in report.outcomes
            if item.record is not None and item.try_number is not None
        )
        survey(
            site.records_dir, policy, work_dir=site.work_dir, exclude=exclude,
        ).apply(actor="automatic-after-run")
    except Exception as error:  # noqa: BLE001 - retention cannot own run outcome
        warnings.warn(
            f"automatic retention failed after the run: {type(error).__name__}: {error}",
            RuntimeWarning,
            stacklevel=2,
        )


def start_watcher(
    records_dir: str | Path, reader: LSFStatusReader | None = None
) -> tuple[Event, Thread]:
    """Start the small queue poller used by ``submit(watch=True)``.

    The injected reader keeps the scheduler boundary explicit in tests. The
    thread is a daemon as a second line of defence behind the bounded join: a
    wedged external command must never acquire authority over process lifetime.
    """

    stop = Event()
    thread = Thread(
        target=_watch,
        args=(records_dir, reader, stop),
        daemon=True,
        name=_WATCH_THREAD_NAME,
    )
    thread.start()
    return stop, thread


def _watch(
    records_dir: str | Path,
    reader: LSFStatusReader | None,
    stop: Event,
) -> None:
    while True:
        try:
            before = live_attempts(records_dir)
            previous = {row.identity: row.observed for row in before}
            rows = observe(records_dir, reader, attempts=before)
        except TransportError as error:
            print(f"[watch disabled] {error}")
            return

        for row in rows:
            state = row.observed
            old_state = previous.get(row.identity)
            if state is not None and state != old_state:
                print(_watch_transition(row, old_state))

        if stop.wait(_WATCH_INTERVAL_SECONDS):
            return


def _watch_transition(row: AttemptStatus, previous: str | None) -> str:
    name = row.job_name or row.identity
    transition = f"{previous} → {row.observed}" if previous else f"→ {row.observed}"
    queued = (
        f" ({row.queue_seconds:.0f}s queued)"
        if row.observed == "running" and row.queue_seconds is not None
        else ""
    )
    return f"[watch] {name} {transition}{queued}"
