"""What the farm says about attempts that are still in flight.

With `bsub -I` a transport blocks from submission until the job is over, so the
durable record has a gap exactly where an operator is most curious: between
`submit_intent` and `terminal` it cannot say whether an invocation is pending in
the queue or running. Nothing was watching, because the thread that could ask
was the thread that was waiting.

This module watches from outside. It reads the attempt directories, asks LSF
once about every live job, and records what it saw.

The invariant it holds:

    An observation is evidence *about* an attempt, never a transition *of* it.

An observer does not own the attempts it watches, so it writes to its own file
beside the record rather than into the log that decides outcomes. One writer
per file, no interleaving with the owner, and nothing an observer records can
change what an attempt concludes. A watcher may be killed, restarted, or run
twice with no effect on any result.

Two by-products fall out of watching. Queue latency per job becomes measurable,
which is the number the pooled-versus-direct question has always lacked. And
because this reads the record rather than the runner, it works unchanged
whether readiness belongs to `hedloom-run`'s loop or to a Dask graph.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping
import json
import os

from hedloom_exec.journal import AttemptJournal, _OBSERVATION_SUFFIX, _require_record_basename
from hedloom_exec.identity import try_name
from hedloom_exec.lsf import CommandResult, CommandUnavailable, SubprocessRunner
from hedloom_exec.transport import TransportError

__all__ = [
    "AttemptStatus",
    "LSFStatusReader",
    "ObservationLog",
    "live_attempts",
    "observe",
    "render",
    "status_of",
]

_LSF_SUBSTRATE = "lsf-interactive"
"""Matched against an attempt's *substrate*, never against what submitted it.

A caller may wrap the queue in a decorator that runs an authored body first, in
which case the transport is named for the wrapper and the queue is named
underneath it. Matching the wrapper's name found nothing, and finding nothing
here is not an error — it is an empty sweep and a queue latency that cannot be
computed, which is exactly the number the pooled-versus-direct question waits
on. The journal records both facts so this can match the right one.
"""

_STATE_WORDS = {
    "PEND": "pending",
    "PSUSP": "pending",
    "WAIT": "pending",
    "RUN": "running",
    "USUSP": "running",
    "SSUSP": "running",
    "DONE": "succeeded",
    "EXIT": "failed",
    "ZOMBI": "failed",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _seconds_between(earlier: str | None, later: str | None) -> float | None:
    if not earlier or not later:
        return None
    try:
        return (
            datetime.fromisoformat(later) - datetime.fromisoformat(earlier)
        ).total_seconds()
    except ValueError:  # pragma: no cover - a record written by another tool
        return None


class ObservationLog:
    """An observer's own append-only file beside one durable record.

    The attempt journal carries the ordering rules the
    recovery argument depends on and has exactly one writer; a second process
    appending to it would interleave with the owner for no benefit, since an
    observation never changes what an attempt concludes.
    """

    def __init__(self, records_dir: str | Path, identity: str) -> None:
        _require_record_basename(identity)
        self.identity = identity
        self.path = Path(records_dir) / f"{identity}{_OBSERVATION_SUFFIX}"

    def entries(self) -> tuple[Mapping[str, Any], ...]:
        try:
            descriptor = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW)
        except FileNotFoundError:
            return ()
        found = []
        with os.fdopen(descriptor, encoding="utf-8") as handle:
            for line in handle:
                if line.strip():
                    try:
                        found.append(json.loads(line))
                    except json.JSONDecodeError:
                        # Observations are independent of attempt state.
                        continue
        return tuple(found)

    def last_state(self, try_number: int) -> str | None:
        entries = tuple(
            entry for entry in self.entries() if entry.get("try") == try_number
        )
        return entries[-1]["state"] if entries else None

    def record(
        self, try_number: int, state: str, **detail: Any
    ) -> Mapping[str, Any] | None:
        """Append a state, but only when it is news.

        A sweep watched every ten seconds would otherwise write six identical
        lines a minute per job. What is worth keeping is the transition, which
        is also what makes queue latency computable afterwards.
        """

        if state == self.last_state(try_number):
            return None
        entry = {
            "at": _now(),
            "try": try_number,
            "state": state,
            "detail": detail,
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        descriptor = os.open(
            self.path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW, 0o666,
        )
        with os.fdopen(descriptor, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, sort_keys=True) + "\n")
        return entry

    def first_at(self, try_number: int, state: str) -> str | None:
        for entry in self.entries():
            if entry.get("try") == try_number and entry.get("state") == state:
                return entry.get("at")
        return None


@dataclass(frozen=True, slots=True)
class AttemptStatus:
    """One row of a sweep: what the record says, and what the farm says."""

    identity: str
    try_number: int | None = None
    job_name: str | None = None
    operation: str | None = None
    phase: str = "unsubmitted"
    outcome: str | None = None
    transport: str | None = None
    substrate: str | None = None
    observed: str | None = None
    submitted_at: str | None = None
    running_at: str | None = None

    @property
    def queue_seconds(self) -> float | None:
        """How long this job waited before the farm started it.

        The per-job dispatch cost, measured rather than assumed. It is what
        decides whether a pooled placement would ever be worth its complexity.
        """

        return _seconds_between(self.submitted_at, self.running_at)

    @property
    def is_live(self) -> bool:
        return self.phase in ("intended", "submitted")


def _created(journal: AttemptJournal) -> Mapping[str, Any]:
    for event in journal.events():
        if event.event == "created":
            return event.data
    return {}


def _submitted_at(journal: AttemptJournal, try_number: int) -> str | None:
    for event in journal.events():
        if event.event == "submit_intent" and event.data.get("try") == try_number:
            return event.at
    return None


def status_of(records_dir: str | Path, identity: str) -> AttemptStatus:
    """Read one record's current-try status and any observations."""

    journal = AttemptJournal(records_dir, identity)
    state = journal.fold()
    created = _created(journal)
    log = ObservationLog(records_dir, identity)
    current = state.current
    number = current.number if current is not None else None
    return AttemptStatus(
        identity=identity,
        try_number=number,
        job_name=try_name(identity, number) if number is not None else None,
        operation=created.get("operation"),
        phase=state.phase,
        outcome=state.outcome,
        transport=state.transport,
        substrate=state.substrate,
        observed=log.last_state(number) if number is not None else None,
        submitted_at=_submitted_at(journal, number) if number is not None else None,
        running_at=log.first_at(number, "running") if number is not None else None,
    )


def live_attempts(records_dir: str | Path) -> tuple[AttemptStatus, ...]:
    """Every attempt under ``records_dir`` that has been submitted and not concluded.

    A directory scan, like the rest of this unit's reading. Honest at prototype
    scale and obviously wrong at any other; an index belongs here only once a
    real sweep makes the scan hurt.
    """

    base = Path(records_dir)
    if not base.is_dir():
        return ()
    found = []
    for journal in AttemptJournal.discover(base):
        status = status_of(base, journal.identity)
        if status.is_live:
            found.append(status)
    return tuple(found)


class LSFStatusReader:
    """One `bjobs` call for every live job, not one per job.

    Asking per attempt would cost a process per invocation per refresh, which for a
    sweep of any size is worse than the thing being watched. One call returns
    every job this user has, and the identities are matched here.

    The format is `-o "job_name stat"` deliberately. Default `bjobs` output
    truncates the job name, and its columns shift when a pending job has no
    execution host, so parsing it would mistake `PEND` for `RUN` on some rows —
    silently wrong in exactly the field being asked about. If the site's LSF is
    too old for `-o`, this refuses and says so rather than guessing;
    `lsf_preflight.py` checks it.
    """

    def __init__(self, runner: Callable[..., CommandResult] | None = None) -> None:
        self._run = runner or SubprocessRunner()

    def states(self) -> Mapping[str, str]:
        """Map job name to observed state for everything this user has queued."""

        try:
            result = self._run(
                ["bjobs", "-noheader", "-o", "job_name stat"]
            )
        except CommandUnavailable as error:
            raise TransportError(
                f"cannot ask LSF for job states: {error}"
            ) from error

        text = f"{result.stdout} {result.stderr}"
        if "Illegal option" in text or "Unknown option" in text:
            raise TransportError(
                "this site's bjobs does not support -o, so job status cannot be "
                "read without guessing at truncated columns. Run "
                "examples/lsf_preflight.py to confirm, and do not fall back to "
                "parsing the default format."
            )
        if result.returncode != 0 and not result.stdout.strip():
            # "No unfinished job found" is the ordinary empty answer.
            return {}

        states: dict[str, str] = {}
        for line in result.stdout.splitlines():
            fields = line.split()
            if len(fields) < 2:
                continue
            name, word = fields[0], fields[-1]
            states[name] = _STATE_WORDS.get(word, "running")
        return states


def observe(
    records_dir: str | Path,
    reader: LSFStatusReader | None = None,
    *,
    attempts: Iterable[AttemptStatus] | None = None,
) -> tuple[AttemptStatus, ...]:
    """Ask the farm once about every live LSF attempt, and record any news.

    Attempts on other substrates are returned unchanged: an in-process
    invocation has no job to ask about, and inventing a state for it would be
    the silent wrongness this unit refuses elsewhere.
    """

    live = tuple(attempts) if attempts is not None else live_attempts(records_dir)
    watched = [item for item in live if item.substrate == _LSF_SUBSTRATE]
    if not watched:
        return live

    states = (reader or LSFStatusReader()).states()
    updated: dict[str, AttemptStatus] = {}
    for item in watched:
        seen = states.get(item.job_name or "")
        if seen is None:
            # Absent from LSF while the record says live: either it has
            # just finished and the owner has not published yet, or something
            # went wrong. Not our call to make — record nothing and leave it
            # to reconciliation, which owns the attempt.
            continue
        log = ObservationLog(records_dir, item.identity)
        assert item.try_number is not None
        log.record(item.try_number, seen, job_name=item.job_name)
        updated[item.identity] = status_of(records_dir, item.identity)

    return tuple(updated.get(item.identity, item) for item in live)


def render(rows: Iterable[AttemptStatus]) -> str:
    """One line per attempt, for a terminal.

    Deliberately plain text. The manifesto's headless rule applies to watching
    too: a view is a replaceable client of the record, so it must not become
    the only place a fact can be seen.
    """

    lines = [f"{'record':<34}{'phase':<11}{'farm':<10}{'queued':>8}"]
    for row in rows:
        queued = row.queue_seconds
        lines.append(
            f"{(row.job_name or row.identity)[:33]:<34}"
            f"{row.outcome or row.phase:<11}"
            f"{row.observed or '-':<10}"
            f"{('-' if queued is None else format(queued, '.0f') + 's'):>8}"
        )
    return "\n".join(lines)
