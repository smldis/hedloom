"""Append-only attempt journal and atomic terminal publication.

The journal is the durable record that outlives any process, worker, executor,
or scheduler handle. Everything a restarted controller needs to reason about an
attempt is derived by folding this file; nothing is inferred from the continued
existence of an in-memory object.

Two ordering rules carry the whole recovery argument:

* ``submit_intent`` is written and flushed **before** a transport is asked to
  accept work, so an accepted submission whose receipt is lost still has a
  durable trace naming the identity to look for.
* ``terminal`` is written **after** the result manifest is atomically visible,
  so a journal that claims a terminal outcome always has readable evidence.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from contextlib import contextmanager
from typing import Any, BinaryIO, Iterator, Mapping
import errno
import fcntl
import json
import os
import shutil
import stat
import tempfile

from hedloom_exec.errors import AttemptError
from hedloom_exec.identity import IdentityError, parse_try_name, try_name
from hedloom_exec.pins import FrozenFile, Pin

__all__ = [
    "AttemptJournal",
    "AttemptState",
    "ClaimNotHeld",
    "ConcurrentClaim",
    "JournalError",
    "JournalEvent",
    "LAYOUT_VERSION",
    "TERMINAL_OUTCOMES",
    "TryState",
]

LAYOUT_VERSION = 3
_FORMAT = "hedloom-attempt-journal"
TERMINAL_OUTCOMES = frozenset({"succeeded", "failed", "cancelled", "unreconciled"})

_EVENTS = frozenset(
    {
        "created",
        "inputs_bound",
        "try_started",
        "submit_intent",
        "submit_receipt",
        "submit_refused",
        "submit_indeterminate",
        "submit_lost",
        "cancel_requested",
        "observed",
        "terminal",
        "reuse_accepted",
        "reuse_withdrawn",
        "placement",
        "workspace_removed",
        "pinned",
        "unpinned",
    }
)


class JournalError(RuntimeError):
    """The durable record is missing, malformed, or internally contradictory."""


class ConcurrentClaim(JournalError, AttemptError):
    """Another caller holds this attempt right now.

    Reported rather than waited on: a second submission of the same attempt is
    the defect, so the honest response is to say who is already doing it.
    """


class ClaimNotHeld(JournalError):
    """A try allocation was attempted outside the record's exclusive claim."""


@dataclass(frozen=True, slots=True)
class JournalEvent:
    seq: int
    at: str
    event: str
    data: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class TryState:
    """The folded view of one execution try within a content record."""

    number: int
    phase: str = "unsubmitted"
    handle: Mapping[str, Any] | None = None
    transport: str | None = None
    substrate: str | None = None
    outcome: str | None = None
    manifest_path: str | None = None
    cancel_requested: bool = False
    cancel_reason: str | None = None
    reuse_accepted: bool = False
    reuse_reason: str | None = None
    placement: Mapping[str, Any] = field(default_factory=dict)
    observations: tuple[Mapping[str, Any], ...] = field(default_factory=tuple)
    started_at: str | None = None
    ended_at: str | None = None
    reuse_withdrawn: bool = False

    @property
    def is_terminal(self) -> bool:
        return self.phase == "terminal"


@dataclass(frozen=True, slots=True)
class AttemptState:
    """The folded view of one content record and all of its tries.

    ``phase`` is one of ``unsubmitted``, ``intended``, ``submitted``, or
    ``terminal``. ``intended`` is the crash window: durable intent exists but no
    receipt does, so whether the external system accepted the work is unknown
    from the record alone and must be settled by discovery.
    """

    identity: str
    tries: tuple[TryState, ...] = field(default_factory=tuple)
    current_try: int | None = None
    pins: tuple[Pin, ...] = field(default_factory=tuple)
    events: tuple[JournalEvent, ...] = field(default_factory=tuple)
    reuse_try: int | None = None

    @property
    def current(self) -> TryState | None:
        if self.current_try is None:
            return None
        return next((item for item in self.tries if item.number == self.current_try), None)

    @property
    def phase(self) -> str:
        return self.current.phase if self.current is not None else "unsubmitted"

    @property
    def handle(self) -> Mapping[str, Any] | None:
        return self.current.handle if self.current is not None else None

    @property
    def transport(self) -> str | None:
        return self.current.transport if self.current is not None else None

    @property
    def substrate(self) -> str | None:
        return self.current.substrate if self.current is not None else None

    @property
    def outcome(self) -> str | None:
        return self.current.outcome if self.current is not None else None

    @property
    def manifest_path(self) -> str | None:
        return self.current.manifest_path if self.current is not None else None

    @property
    def cancel_requested(self) -> bool:
        return self.current.cancel_requested if self.current is not None else False

    @property
    def cancel_reason(self) -> str | None:
        return self.current.cancel_reason if self.current is not None else None

    @property
    def reuse_accepted(self) -> bool:
        return self.current.reuse_accepted if self.current is not None else False

    @property
    def reuse_reason(self) -> str | None:
        return self.current.reuse_reason if self.current is not None else None

    @property
    def placement(self) -> Mapping[str, Any]:
        return self.current.placement if self.current is not None else {}

    @property
    def observations(self) -> tuple[Mapping[str, Any], ...]:
        return self.current.observations if self.current is not None else ()

    @property
    def is_terminal(self) -> bool:
        return self.phase == "terminal"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _fsync_directory(path: Path) -> None:
    """Persist a directory entry, not just a file's contents.

    Without this, `os.replace` and the creation of `events.jsonl` are not
    crash-durable: the data survives but the name pointing at it can be lost.
    Both ordering rules above depend on the entry, not only the bytes.
    """

    try:
        descriptor = os.open(path, os.O_RDONLY)
    except (NotADirectoryError, FileNotFoundError):  # pragma: no cover
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class AttemptJournal:
    """One record's durable directory of events and per-try manifests.

    The directory layout is deliberately plain so that an operator, a script, a
    CI job, or an agent can read the same facts without this package.
    """

    def __init__(self, records_dir: str | os.PathLike[str], identity: str) -> None:
        self.identity = identity
        self.directory = Path(records_dir) / identity
        self.log_path = self.directory / "events.jsonl"
        self.manifest_directory = self.directory / "manifest"
        self.lock_path = self.directory / "claim.lock"
        self._next_seq: int | None = None
        self._claim_held = False

    def exists(self) -> bool:
        """Whether the journal has begun recording events."""
        handle = self._open_log()
        if handle is None:
            return False
        with handle:
            self._read_header(handle)
            return bool(handle.read(1))

    @classmethod
    def discover(cls, records_dir: str | os.PathLike[str]) -> Iterator[AttemptJournal]:
        """Find journal locations in identity order without reading workspace files.

        A missing root raises an OS error. Callers with optional roots can
        treat an absent root as empty before scanning.
        """
        root = Path(records_dir)
        for directory in sorted(root.iterdir()):
            try:
                parse_try_name(directory.name)
            except IdentityError:
                pass
            else:
                if not directory.is_symlink():
                    # The default work root can sit beside its journal, and
                    # the workspace can contain files named by the author.
                    continue

            journal = cls(root, directory.name)
            try:
                mode = journal.log_path.lstat().st_mode
            except (FileNotFoundError, NotADirectoryError):
                continue
            if directory.is_symlink() or stat.S_ISLNK(mode):
                raise JournalError(f"attempt evidence is outside the records root for {journal.identity}")
            if not stat.S_ISREG(mode):
                raise JournalError(f"attempt {journal.identity} has an invalid event log")
            try:
                try_name(journal.identity, 0)
            except IdentityError as error:
                raise JournalError(f"invalid attempt record name {journal.identity!r}") from error
            if journal.exists():
                yield journal

    def manifest_path(self, try_number: int) -> Path:
        """Return the immutable manifest address for one try."""

        if (
            not isinstance(try_number, int)
            or isinstance(try_number, bool)
            or try_number < 0
        ):
            raise JournalError("try number must be a non-negative integer")
        return self.manifest_directory / f"{try_number}.json"

    def _write_header(self, directory: Path) -> None:
        header = {
            "format": _FORMAT,
            "layout_version": LAYOUT_VERSION,
            "identity": self.identity,
        }
        with (directory / self.log_path.name).open("x", encoding="utf-8") as handle:
            handle.write(json.dumps(header, sort_keys=True, separators=(",", ":")) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        _fsync_directory(directory)

    def _create_record(self) -> None:
        """Publish the directory and its header-only journal in one rename."""

        self.directory.parent.mkdir(parents=True, exist_ok=True)
        staging = Path(
            tempfile.mkdtemp(
                dir=self.directory.parent, prefix=f".{self.identity}.partial-"
            )
        )
        try:
            self._write_header(staging)
            try:
                os.rename(staging, self.directory)
            except OSError as error:
                if error.errno not in (errno.ENOTEMPTY, errno.EEXIST, errno.EXDEV):
                    raise
                return
            _fsync_directory(self.directory.parent)
        finally:
            shutil.rmtree(staging, ignore_errors=True)

    def _open_log(self) -> BinaryIO | None:
        try:
            directory_mode = self.directory.lstat().st_mode
        except FileNotFoundError:
            return None
        if not stat.S_ISDIR(directory_mode):
            raise JournalError(f"attempt {self.identity} is not a real record directory")
        try:
            log_mode = self.log_path.lstat().st_mode
        except FileNotFoundError as error:
            raise JournalError(
                f"attempt {self.identity} has no recognised layout header"
            ) from error
        if not stat.S_ISREG(log_mode):
            raise JournalError(f"attempt {self.identity} has an invalid event log")
        descriptor = os.open(self.log_path, os.O_RDONLY | os.O_NOFOLLOW)
        return os.fdopen(descriptor, "rb")

    def _read_header(self, handle: BinaryIO) -> int:
        line = handle.readline()
        try:
            if not line.endswith(b"\n"):
                raise ValueError("incomplete header line")
            header = json.loads(line)
            if not isinstance(header, dict) or header.get("format") != _FORMAT:
                raise ValueError("unknown journal format")
            version = header.get("layout_version")
            if type(version) is not int:
                raise ValueError("invalid layout version")
        except ValueError as error:
            raise JournalError(
                f"attempt {self.identity} has no recognised layout header"
            ) from error
        if version != LAYOUT_VERSION:
            raise JournalError(
                f"attempt {self.identity} declares unsupported layout {version}; "
                f"this version reads layout {LAYOUT_VERSION} only"
            )
        if header.get("identity") != self.identity:
            raise JournalError(f"attempt {self.identity} does not match the journal header identity")
        return len(line)

    def _require_header(self) -> None:
        handle = self._open_log()
        if handle is not None:
            with handle:
                self._read_header(handle)

    @contextmanager
    def claim(self) -> Iterator[None]:
        """Hold this record exclusively while deciding what to do with it.

        Reading the record, recording intent, and submitting must be one
        indivisible step. Without it two controllers -- or two threads of one
        plan runner -- can both fold an unsubmitted state and both submit,
        producing two real jobs for one try. An advisory lock on a file in
        the attempt directory is enough: every writer goes through here.

        ==== DEVNOTE =============================================
        DEVNOTE/TODO -- REVIEW BEFORE ANY MULTI-HOST USE. Raised 2026-08-16.

        "An advisory lock on a file is enough" assumes a filesystem that
        honours the lock. **A study root on NFS may not be one, and it does
        not say so.** This is the weakest load-bearing assumption in the whole
        durability argument.

        Partly measured on 2026-08-28, on the study root this prototype's one
        user actually runs against, and that measurement is now the **assumed
        deployment**: NFSv3, mounted `local_lock=none`, with `nlockmgr`
        registered. On that root, two open file descriptions in one process
        contend correctly -- the second `flock` is refused -- so the claim
        separates threads of one runner there as it does on ext4.

        What that settles is the *precondition* and the single-process case.
        It does not settle the case this note is actually about: **two hosts
        contending has still never been tested.** A configuration that permits
        cross-host locking is not evidence that cross-host locking happens.

        Note also that the two properties trade against each other, which is
        easy to miss when tuning a mount: `local_lock=flock` keeps `flock`
        node-local, which preserves per-description semantics but breaks the
        cross-host exclusion entirely; `local_lock=none` forwards to the
        server. The claim needs both, and only the latter can give both.

        A different farm is a different answer. `docs/guide/first-farm-run.md`
        carries the checks to run before trusting a new study root, and they
        are the user-facing form of this note.

        What can go wrong, all of it silently -- `flock()` returns success in
        every case below:

        * Linux emulates `flock` over NFS with POSIX byte-range locks, but the
          `local_lock=` mount option turns that off. Mounted `local_lock=flock`
          or `local_lock=all`, the lock becomes **node-local**: two hosts both
          acquire it and neither is told.
        * NFSv3 mounted `-o nolock` is the same story, and is common on
          clusters that had lockd trouble.
        * NFSv3 needs `rpc.statd`/`lockd` alive; NFSv4 locks are **leases**, so
          a client partitioned past its lease can have a lock revoked while it
          still believes it holds it.

        And the consequence is worse than duplicate jobs. The lock is what
        makes "exactly one writer" true, and `events.jsonl` is appended with
        `O_APPEND` -- which **NFS does not make atomic**, because the client
        resolves the offset itself. So a lock that silently degrades does not
        merely produce two `bsub` jobs for one identity: it can interleave or
        overwrite records in the journal that every recovery, reuse and
        identity decision is read back from. The durable record starts lying.

        A second NFS hazard, which the atomic record publication below does
        *not* remove: attribute caching. `acdirmin`/`acdirmax` let a second
        host see a record directory from a cached listing before `events.jsonl`
        is visible in it, and header validation then raises rather than reporting
        a claimed record. `_create_record` closes that window on one host by
        publishing the record complete; it can do nothing about another host's
        cache. Same symptom as the initialisation race fixed on 2026-08-28,
        different cause, and only the local half is fixed.

        Per-try manifest publication uses atomic `rename()` and stays under
        this record claim together with the terminal event.
        The historical TLA+ counterexample that found unlocked publication is
        documented in `docs/internals/attempt-claim-protocol.md`.

        Not reachable today, which is why this is a flag and not a fix: one
        process runs the plan, the Dask cluster is in-process, and two separate
        `open()` calls in one process do contend on `flock` correctly -- on
        ext4 by construction, and measured on the assumed NFS root above. The
        exposure opens with (a) two controllers against one root -- two people,
        or the same study started twice on two login hosts -- and (b) pooled
        placement, where journals would be written from farm nodes; see
        `hedloom/design/pooled-placement-plan.md` section 2, which defers that design for
        this reason.

        Options to weigh when it is picked up, cheapest first:

        1. **Detect rather than trust.** At run start, read the mount options
           for the study root from `/proc/mounts`; if it is NFS with
           `local_lock` or `nolock`, refuse or say so loudly. This is the house
           style -- refuse rather than guess -- and it is maybe thirty lines.
        2. **Replace the lock with an NFS-safe idiom.** `O_CREAT|O_EXCL` is
           atomic on NFSv4 but was not on v3; the portable one is the classic
           `link()`-then-check-`st_nlink == 2` dance, which holds on both.
        3. **Do not share a root across controllers** -- partition by run. Safe,
           but cross-run reuse is the entire point, so this costs the feature.
        4. **Ask the substrate instead** -- `bjobs -J <try-name>` before
           submitting. Racy on its own, and `discovery_is_authoritative`
           already encodes a better version of this idea.

        Do not treat the current single-host green test suite as evidence about
        any of this. It is evidence that the lock works on a local filesystem,
        and the 2026-08-28 measurement extends that to one process on one
        known NFS root. Neither is evidence about two hosts.
        ==== END DEVNOTE =========================================
        """

        if not (self.directory.exists() or self.directory.is_symlink()):
            self._create_record()
        self._require_header()
        descriptor = os.open(self.lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o644)
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            os.close(descriptor)
            if error.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            raise ConcurrentClaim(
                f"attempt {self.identity} is already being launched by "
                f"another caller"
            ) from error
        try:
            events, complete_length, raw_length = self._event_prefix()
            self._fold_events(events)
            if complete_length != raw_length:
                # The newline completes an event. Only the unfinished suffix
                # can be removed, after validating the surviving prefix.
                descriptor_log = os.open(self.log_path, os.O_RDWR | os.O_NOFOLLOW)
                with os.fdopen(descriptor_log, "r+b") as handle:
                    handle.truncate(complete_length)
                    handle.flush()
                    os.fsync(handle.fileno())
            self._next_seq = len(events)
            self._claim_held = True
            yield
        finally:
            self._claim_held = False
            self._next_seq = None
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                os.close(descriptor)

    def begin_try(self, *, actor: str | None = None) -> int:
        """Reserve and durably record the next try while the claim is held.

        An allocated but never submitted try is resumed.  Terminal tries move
        to the next unbounded number.  The marker is fsynced before this method
        returns, so every later transport call has a recoverable job name.
        """

        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot allocate a try without its claim"
            )
        state = self.fold()
        current = state.current
        if current is not None and current.phase == "unsubmitted":
            return current.number
        number = 0 if current is None else current.number + 1
        data: dict[str, Any] = {"try": number}
        if actor is not None:
            data["actor"] = actor
        self.append("try_started", **data)
        return number

    def append(self, event: str, /, **data: Any) -> JournalEvent:
        """Durably append one event, flushing before returning.

        The flush is the point of the method: a caller may crash immediately
        after it returns, and the record must already be on disk.
        """

        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot append without its claim"
            )
        if self._next_seq is None:
            raise JournalError(
                f"attempt {self.identity} must reacquire its claim after an append failure"
            )
        if event not in _EVENTS:
            raise JournalError(f"unknown journal event {event!r}")
        try_number = data.get("try")
        if (
            not isinstance(try_number, int)
            or isinstance(try_number, bool)
            or try_number < 0
        ):
            raise JournalError(f"journal event {event!r} requires a non-negative try")
        record = {
            "seq": self._next_seq,
            "at": _now(),
            "event": event,
            "data": data,
        }
        line = json.dumps(record, sort_keys=True, separators=(",", ":"))
        try:
            descriptor = os.open(self.log_path, os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write((line + "\n").encode("utf-8"))
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            self._next_seq = None
            raise
        self._next_seq += 1
        return JournalEvent(record["seq"], record["at"], event, data)

    def _event_prefix(self) -> tuple[tuple[JournalEvent, ...], int, int]:
        handle = self._open_log()
        if handle is None:
            return (), 0, 0
        with handle:
            header_length = self._read_header(handle)
            raw = handle.read()
        complete_length = raw.rfind(b"\n") + 1
        parsed: list[JournalEvent] = []
        for index, line in enumerate(raw[:complete_length].splitlines()):
            try:
                record = json.loads(line)
            except ValueError as error:
                raise JournalError(
                    f"attempt {self.identity} has a malformed journal line {index}"
                ) from error
            if (
                not isinstance(record, dict)
                or type(record.get("seq")) is not int
                or record["seq"] != index
                or not isinstance(record.get("at"), str)
                or not isinstance(record.get("event"), str)
                or record["event"] not in _EVENTS
                or not isinstance(record.get("data"), dict)
            ):
                raise JournalError(
                    f"attempt {self.identity} has a structurally invalid journal line {index}"
                )
            parsed.append(
                JournalEvent(
                    seq=record["seq"],
                    at=record["at"],
                    event=record["event"],
                    data=record["data"],
                )
            )
        return tuple(parsed), header_length + complete_length, header_length + len(raw)

    def events(self) -> tuple[JournalEvent, ...]:
        events, complete_length, raw_length = self._event_prefix()
        if complete_length != raw_length:
            raise JournalError(f"attempt {self.identity} has an incomplete event tail")
        return events

    def fold(self) -> AttemptState:
        """Derive current state from the durable record alone."""
        return self._fold_events(self.events())

    def snapshot(self) -> tuple[AttemptState, tuple[str, ...]]:
        """Read a live journal prefix without a claim, repair, or scheduler I/O."""
        events, complete_length, raw_length = self._event_prefix()
        diagnostics = ("incomplete event tail",) if complete_length != raw_length else ()
        return self._fold_events(events), diagnostics

    def _fold_events(self, events) -> AttemptState:
        tries: dict[int, dict[str, Any]] = {}
        pins: dict[str, Pin] = {}
        reuse_try = None
        for item in events:
            number = item.data.get("try")
            if (
                not isinstance(number, int)
                or isinstance(number, bool)
                or number < 0
            ):
                raise JournalError(
                    f"attempt {self.identity} has event {item.event!r} without "
                    "a valid try number"
                )
            if item.event == "try_started":
                if number in tries:
                    raise JournalError(
                        f"attempt {self.identity} starts try {number} more than once"
                    )
                tries[number] = {
                    "number": number,
                    "phase": "unsubmitted",
                    "handle": None,
                    "transport": None,
                    "substrate": None,
                    "outcome": None,
                    "manifest_path": None,
                    "cancel_requested": False,
                    "cancel_reason": None,
                    "reuse_accepted": False,
                    "reuse_reason": None,
                    "reuse_withdrawn": False,
                    "placement": {},
                    "observations": [],
                    "started_at": item.at,
                    "ended_at": None,
                }
                continue
            if number not in tries:
                raise JournalError(
                    f"attempt {self.identity} records {item.event!r} for try "
                    f"{number} before try_started"
                )
            current = tries[number]
            if item.event == "pinned":
                pin_id = item.data.get("pin_id")
                if not isinstance(pin_id, str) or pin_id in pins:
                    raise JournalError(
                        f"attempt {self.identity} records invalid pin id {pin_id!r}"
                    )
                pins[pin_id] = Pin(
                    pin_id=pin_id, identity=self.identity, try_number=number,
                    workspace=item.data.get("workspace", ""),
                    contents=tuple(
                        FrozenFile(**entry)
                        for entry in item.data.get("contents", ())
                    ),
                    reason=item.data.get("reason", ""),
                    actor=item.data.get("actor", ""), at=item.at,
                    layout=item.data.get("layout"),
                    froze=bool(item.data.get("froze")),
                )
            elif item.event == "unpinned":
                from dataclasses import replace

                pin_id = item.data.get("pin_id")
                if pin_id not in pins or not pins[pin_id].is_active:
                    raise JournalError(
                        f"attempt {self.identity} releases unknown pin {pin_id!r}"
                    )
                pins[pin_id] = replace(
                    pins[pin_id], released_at=item.at,
                    released_by=item.data.get("actor"),
                    released_reason=item.data.get("reason"),
                )
            elif item.event == "submit_intent":
                current["phase"] = "intended"
                current["transport"] = item.data.get("transport")
                current["substrate"] = (
                    item.data.get("substrate") or current["transport"]
                )
            elif item.event == "submit_receipt":
                current["phase"] = "submitted"
                current["handle"] = item.data.get("handle")
            elif item.event in ("submit_refused", "submit_lost"):
                current["phase"] = "unsubmitted"
                current["handle"] = None
            elif item.event == "submit_indeterminate":
                current["phase"] = "intended"
            elif item.event == "cancel_requested":
                current["cancel_requested"] = True
                current["cancel_reason"] = item.data.get("reason")
            elif item.event == "placement":
                current["placement"] = {
                    key: value for key, value in item.data.items() if key != "try"
                }
            elif item.event == "reuse_accepted":
                reason = item.data.get("reason")
                actor = item.data.get("actor")
                if (
                    current["phase"] != "terminal"
                    or current["reuse_withdrawn"]
                    or item.data.get("outcome") != current["outcome"]
                    or not isinstance(reason, str)
                    or not reason.strip()
                    or not isinstance(actor, str)
                    or not actor.strip()
                ):
                    raise JournalError(
                        f"attempt {self.identity} accepts an ineligible try {number}"
                    )
                current["reuse_accepted"] = True
                current["reuse_reason"] = reason
                reuse_try = number
            elif item.event == "reuse_withdrawn":
                if current["phase"] != "terminal":
                    raise JournalError(
                        f"attempt {self.identity} withdraws non-terminal try {number}"
                    )
                current["reuse_withdrawn"] = True
                if reuse_try == number:
                    reuse_try = None
            elif item.event == "observed":
                current["observations"].append(
                    {key: value for key, value in item.data.items() if key != "try"}
                )
            elif item.event == "terminal":
                outcome = item.data.get("outcome")
                manifest = self.manifest_path(number)
                if (
                    current["ended_at"] is not None
                    or not isinstance(outcome, str)
                    or outcome not in TERMINAL_OUTCOMES
                    or item.data.get("manifest") != manifest.relative_to(self.directory).as_posix()
                    or item.data.get("promote") is not (outcome == "succeeded")
                ):
                    raise JournalError(
                        f"attempt {self.identity} has invalid terminal evidence for try {number}"
                    )
                current["phase"] = "terminal"
                current["outcome"] = outcome
                current["manifest_path"] = str(manifest)
                current["ended_at"] = item.at
                if item.data["promote"]:
                    reuse_try = number

        folded: list[TryState] = []
        for number in sorted(tries):
            values = tries[number]
            values["observations"] = tuple(values["observations"])
            folded.append(TryState(**values))
        return AttemptState(
            identity=self.identity,
            tries=tuple(folded),
            current_try=folded[-1].number if folded else None,
            pins=tuple(pins.values()),
            events=events,
            reuse_try=reuse_try,
        )

    def _publish_json(self, path: Path, document: Mapping[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(f"{path.name}.partial")
        payload = json.dumps(document, sort_keys=True, indent=2) + "\n"
        with open(temporary, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)

    def withdraw_reuse(self, try_number: int) -> AttemptState:
        """Permanently disqualify a terminal try while holding the claim."""

        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot withdraw reuse without its claim"
            )
        self.manifest_path(try_number)  # Validate the supplied number.
        state = self.fold()
        selected = next((item for item in state.tries if item.number == try_number), None)
        if selected is None or not selected.is_terminal:
            raise JournalError(
                f"attempt {self.identity} try {try_number} is not terminal"
            )
        if selected.reuse_withdrawn:
            return state
        self._read_terminal_manifest(selected)
        self.append("reuse_withdrawn", **{"try": try_number})
        return self.fold()

    def publish_terminal(
        self, *, try_number: int, outcome: str, manifest: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        """Publish the manifest before committing the terminal outcome and promotion."""

        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot publish without its claim"
            )
        if outcome not in TERMINAL_OUTCOMES:
            raise JournalError(f"unknown terminal outcome {outcome!r}")
        path = self.manifest_path(try_number)
        state = self.fold()
        if state.current_try != try_number or state.is_terminal:
            raise JournalError(
                f"attempt {self.identity} try {try_number} is not the active try"
            )
        if path.exists():
            raise JournalError(
                f"attempt {self.identity} try {try_number} already has a manifest"
            )
        document = {
            "attempt": self.identity,
            "try": try_number,
            "outcome": outcome,
            "published_at": _now(),
            "result": dict(manifest),
        }
        self._publish_json(path, document)
        self._commit_terminal(try_number, outcome)
        return document

    def _commit_terminal(self, try_number: int, outcome: str, *, repaired: bool = False) -> None:
        path = self.manifest_path(try_number)
        # A visible manifest may have survived an interruption before the
        # directory was flushed. Sync both entries before referencing it.
        _fsync_directory(path.parent)
        _fsync_directory(self.directory)
        data = {
            "try": try_number,
            "outcome": outcome,
            "manifest": path.relative_to(self.directory).as_posix(),
            "promote": outcome == "succeeded",
        }
        if repaired:
            data["repaired"] = True
        self.append("terminal", **data)

    def _recover_terminal(self, selected: TryState) -> Mapping[str, Any] | None:
        """Finish a terminal publication whose manifest survived the interruption."""
        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot recover terminal evidence without its claim"
            )
        if selected.is_terminal:
            return self._read_terminal_manifest(selected)
        document = self.read_manifest(selected.number)
        if document is not None:
            self._commit_terminal(selected.number, document["outcome"], repaired=True)
        return document

    def _read_terminal_manifest(self, selected: TryState) -> Mapping[str, Any]:
        document = self.read_manifest(selected.number)
        if not selected.is_terminal or document is None or document["outcome"] != selected.outcome:
            raise JournalError(
                f"attempt {self.identity} try {selected.number} has missing or "
                "inconsistent terminal evidence"
            )
        return document

    def read_manifest(
        self, try_number: int | None = None
    ) -> Mapping[str, Any] | None:
        """Read one try manifest, or the committed reuse candidate by default."""

        if try_number is None:
            state = self.fold() if self._claim_held else self.snapshot()[0]
            if state.reuse_try is None:
                return None
            selected = next(item for item in state.tries if item.number == state.reuse_try)
            return self._read_terminal_manifest(selected)
        self._require_header()
        path = self.manifest_path(try_number)
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
            if (
                not isinstance(document, dict)
                or document.get("attempt") != self.identity
                or type(document.get("try")) is not int
                or document["try"] != try_number
                or not isinstance(document.get("outcome"), str)
                or document["outcome"] not in TERMINAL_OUTCOMES
                or not isinstance(document.get("published_at"), str)
                or not isinstance(document.get("result"), dict)
            ):
                raise ValueError("invalid manifest fields")
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as error:
            raise JournalError(
                f"attempt {self.identity} has an unreadable try {try_number} manifest"
            ) from error
        return document
