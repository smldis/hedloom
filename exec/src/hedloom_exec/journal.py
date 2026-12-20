"""Append-only attempt journal and terminal publication.

The journal is the durable record that outlives any process, worker, executor,
or scheduler handle. Everything a restarted controller needs to reason about an
attempt is derived by folding this file; nothing is inferred from the continued
existence of an in-memory object.

Two ordering rules carry the whole recovery argument:

* ``submit_intent`` is written and flushed **before** a transport is asked to
  accept work, so an accepted submission whose receipt is lost still has a
  durable trace naming the identity to look for.
* ``terminal`` commits the manifest, outcome, and success promotion together,
  so a terminal try always has its evidence in the same complete line.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from contextlib import contextmanager
from threading import get_ident
from typing import Any, BinaryIO, Iterator, Mapping
from uuid import uuid4
import errno
import fcntl
import json
import os
import re
import stat

from hedloom_exec.errors import AttemptError
from hedloom_exec.identity import IdentityError, _SAFE, try_name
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

LAYOUT_VERSION = 7
_FORMAT = "hedloom-attempt-journal"
_OBSERVATION_SUFFIX = ".observations.jsonl"
TERMINAL_OUTCOMES = frozenset({"succeeded", "failed", "cancelled", "unreconciled"})

_EVENTS = frozenset(
    {
        "created",
        "inputs_bound",
        "delegated_request",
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
        "workspace_removal_pending",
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
    manifest: Mapping[str, Any] | None = None
    cancel_requested: bool = False
    cancel_reason: str | None = None
    reuse_accepted: bool = False
    reuse_reason: str | None = None
    placement: Mapping[str, Any] = field(default_factory=dict)
    observations: tuple[Mapping[str, Any], ...] = field(default_factory=tuple)
    started_at: str | None = None
    ended_at: str | None = None
    reuse_withdrawn: bool = False
    workspace_removal_pending: Mapping[str, Any] | None = None
    workspace_removed: bool = False
    request: Mapping[str, Any] | None = None

    @property
    def is_terminal(self) -> bool:
        return self.phase == "terminal"


@dataclass(frozen=True, slots=True)
class AttemptState:
    """The folded view of one content record and all of its tries.

    ``phase`` is one of ``unsubmitted``, ``intended``, ``submitted``, ``pending``, or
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
        return self.try_at(self.current_try)

    def try_at(self, number: int) -> TryState | None:
        if type(number) is not int or number < 0:
            raise JournalError("try number must be a non-negative integer")
        return next((item for item in self.tries if item.number == number), None)

    @property
    def reuse_manifest(self) -> Mapping[str, Any] | None:
        selected = self.try_at(self.reuse_try) if self.reuse_try is not None else None
        return selected.manifest if selected is not None else None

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
    def manifest(self) -> Mapping[str, Any] | None:
        current = self.current
        return current.manifest if current is not None else None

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

    The journal's directory entry must survive a crash before any
    transport call can rely on a recorded intent.
    """

    try:
        descriptor = os.open(path, os.O_RDONLY)
    except (NotADirectoryError, FileNotFoundError):  # pragma: no cover
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _require_record_basename(identity: str) -> None:
    if (
        not isinstance(identity, str)
        or _SAFE.fullmatch(identity) is None
        or identity.endswith(".observations")
    ):
        raise JournalError(f"invalid attempt record basename {identity!r}")


class AttemptJournal:
    """One computation's append-only journal in the records root."""

    def __init__(self, records_dir: str | os.PathLike[str], identity: str) -> None:
        _require_record_basename(identity)
        self.identity = identity
        self.root = Path(records_dir)
        self.log_path = self.root / f"{identity}.jsonl"
        self.layout = LAYOUT_VERSION
        self._next_seq: int | None = None
        self._claimed_log: BinaryIO | None = None
        self._claim_owner: tuple[int, int] | None = None

    @property
    def _claim_held(self) -> bool:
        return self._claim_owner == (os.getpid(), get_ident())

    def exists(self) -> bool:
        """Whether the journal has begun recording events."""
        with self._reading_log() as handle:
            if handle is None:
                return False
            self._read_header(handle)
            return bool(handle.read(1))

    @classmethod
    def discover(cls, records_dir: str | os.PathLike[str]) -> Iterator[AttemptJournal]:
        """Find journal locations in identity order without reading workspace files.

        A missing root raises an OS error. Callers with optional roots can
        treat an absent root as empty before scanning.
        """
        root = Path(records_dir)
        for path in sorted(root.iterdir()):
            if not path.name.startswith("hedloom-") or path.name.endswith(_OBSERVATION_SUFFIX):
                continue
            flat = path.suffix == ".jsonl"
            identity = path.stem if flat else path.name
            try:
                try_name(identity, 0)
            except IdentityError as error:
                if flat:
                    raise JournalError(f"invalid attempt record name {identity!r}") from error
                continue
            journal = cls(root, identity)
            if not flat:
                journal._refuse_legacy_record()
            if journal.exists():
                yield journal

    def _create_record(self) -> None:
        """Publish a complete header without replacing an existing journal."""

        self.root.mkdir(parents=True, exist_ok=True)
        staging = self.root / f".{self.identity}.partial-{uuid4().hex}"
        descriptor = os.open(
            staging, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o666,
        )
        try:
            header = {"format": _FORMAT, "layout_version": LAYOUT_VERSION, "identity": self.identity}
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(header, sort_keys=True, separators=(",", ":")) + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(staging, self.log_path)
            except FileExistsError:
                # Another creator published the path. Claim and validate it.
                pass
        finally:
            staging.unlink()
            _fsync_directory(self.root)

    def _refuse_legacy_record(self) -> None:
        legacy = self.root / self.identity
        if legacy.exists() or legacy.is_symlink():
            raise JournalError(
                f"legacy attempt record at {legacy}. Use a fresh records directory "
                "or open the record with its matching checkout."
            )

    def _log_stat(self) -> os.stat_result | None:
        try:
            metadata = self.log_path.lstat()
        except FileNotFoundError:
            self._refuse_legacy_record()
            return None
        if not stat.S_ISREG(metadata.st_mode):
            raise JournalError(f"attempt {self.identity} has an invalid event log")
        return metadata

    def _open_log(self, *, writable: bool = False) -> BinaryIO | None:
        if self._log_stat() is None:
            return None
        flags = os.O_RDWR | os.O_APPEND if writable else os.O_RDONLY
        descriptor = os.open(self.log_path, flags | os.O_NOFOLLOW)
        return os.fdopen(descriptor, "r+b" if writable else "rb")

    def _require_current_log(self, handle: BinaryIO) -> None:
        metadata = self._log_stat()
        if metadata is None or not os.path.samestat(metadata, os.fstat(handle.fileno())):
            raise JournalError(f"attempt {self.identity} journal was replaced during its claim")

    @contextmanager
    def _reading_log(self) -> Iterator[BinaryIO | None]:
        if self._claim_held:
            handle = self._claimed_log
            assert handle is not None
            self._require_current_log(handle)
            handle.seek(0)
            yield handle
            self._require_current_log(handle)
        else:
            handle = self._open_log()
            if handle is None:
                yield None
            else:
                with handle:
                    yield handle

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
        if version not in (6, LAYOUT_VERSION):
            raise JournalError(
                f"attempt {self.identity} declares unsupported layout {version}; "
                f"this version reads layouts 6 and {LAYOUT_VERSION}"
            )
        if header.get("identity") != self.identity:
            raise JournalError(f"attempt {self.identity} does not match the journal header identity")
        self.layout = version
        return len(line)

    @contextmanager
    def claim(self, *, create: bool = True) -> Iterator[None]:
        """Hold this record exclusively while deciding what to do with it.

        Reading the record, recording intent, and submitting must be one
        indivisible step. Without it two controllers -- or two threads of one
        plan runner -- can both fold an unsubmitted state and both submit,
        producing two real jobs for one try. Every writer locks the journal
        and uses the same open file description throughout the claim.

        ==== DEVNOTE =============================================
        DEVNOTE/TODO -- REVIEW BEFORE ANY MULTI-HOST USE. Raised 2026-08-16.

        "An advisory lock on a file is enough" assumes a filesystem that
        honours the lock. **A study root on NFS may not be one, and it does
        not say so.** This is the weakest load-bearing assumption in the whole
        durability argument.

        Earlier tests of a separate claim file observed contention between
        open descriptions within one process on NFSv3 with `local_lock=none`
        and `nlockmgr` registered. Layout 5 uses the journal descriptor and
        exercises contention across processes on a local filesystem.
        Cross-host contention on NFS remains unverified.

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
        makes "exactly one writer" true, and the journal is appended with
        `O_APPEND` -- which **NFS does not make atomic**, because the client
        resolves the offset itself. So a lock that silently degrades does not
        merely produce two `bsub` jobs for one identity: it can interleave or
        overwrite records in the journal that every recovery, reuse and
        identity decision is read back from. The durable record starts lying.

        NFS attribute caching also affects file visibility between hosts.
        Hard-link publication makes the complete header visible as one entry
        on the writing host. Cross-host visibility remains unverified.

        Terminal publication appends the manifest under this record claim.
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

        The current suite verifies locking on a local filesystem. The earlier
        NFS measurement used a separate claim file in one process.
        ==== END DEVNOTE =========================================
        """

        if self._log_stat() is None:
            if not create:
                raise JournalError(f"attempt {self.identity} journal is missing")
            self._create_record()
        handle = self._open_log(writable=True)
        if handle is None:
            raise JournalError(f"attempt {self.identity} journal disappeared before claim")
        with handle:
            descriptor = handle.fileno()
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                if error.errno not in (errno.EACCES, errno.EAGAIN):
                    raise
                raise ConcurrentClaim(
                    f"attempt {self.identity} is already being launched by "
                    f"another caller"
                ) from error
            self._claimed_log = handle
            owner = (os.getpid(), get_ident())
            self._claim_owner = owner
            try:
                events, complete_length, raw_length = self._event_prefix()
                self._fold_events(events)
                if not events:
                    # The file can appear before its publisher syncs the link.
                    _fsync_directory(self.root)
                if complete_length != raw_length:
                    # Preserve the validated prefix and drop only the torn tail.
                    self._require_current_log(handle)
                    os.ftruncate(descriptor, complete_length)
                    handle.seek(0, os.SEEK_END)
                    os.fsync(descriptor)
                self._require_current_log(handle)
                self._next_seq = len(events)
                yield
            finally:
                self._claim_owner = None
                self._claimed_log = None
                self._next_seq = None
                if os.getpid() == owner[0]:
                    fcntl.flock(descriptor, fcntl.LOCK_UN)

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
        if current is not None and current.phase == "pending":
            raise JournalError("cannot supersede a pending delegated request")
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
        if event == "delegated_request" and self.layout < 7:
            raise JournalError("delegated requests require journal layout 7")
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
        line = (json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
        handle = self._claimed_log
        assert handle is not None
        try:
            self._require_current_log(handle)
            handle.seek(0, os.SEEK_END)
            descriptor = handle.fileno()
            # Keep writes out of the reader buffer so close cannot retry them
            # after this claim releases the lock.
            if os.write(descriptor, line) != len(line):
                raise OSError(errno.EIO, "short attempt journal write")
            os.fsync(descriptor)
            self._require_current_log(handle)
        except (JournalError, OSError):
            self._next_seq = None
            raise
        self._next_seq += 1
        return JournalEvent(record["seq"], record["at"], event, data)

    def _event_prefix(self) -> tuple[tuple[JournalEvent, ...], int, int]:
        with self._reading_log() as handle:
            if handle is None:
                return (), 0, 0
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
                or (record["event"] == "delegated_request" and self.layout < 7)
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
                if tries and tries[next(reversed(tries))]["phase"] == "pending":
                    raise JournalError("cannot supersede a pending delegated request")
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
                    "manifest": None,
                    "cancel_requested": False,
                    "cancel_reason": None,
                    "reuse_accepted": False,
                    "reuse_reason": None,
                    "reuse_withdrawn": False,
                    "workspace_removal_pending": None,
                    "workspace_removed": False,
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
            if (current["manifest"] is not None or current.get("request")) and item.event in {
                "submit_intent", "submit_receipt", "submit_refused",
                "submit_lost", "submit_indeterminate",
            }:
                raise JournalError(
                    f"attempt {self.identity} records {item.event!r} after terminal try {number} or delegated request"
                )
            if item.event == "pinned":
                pin_id = item.data.get("pin_id")
                if (
                    not isinstance(pin_id, str) or pin_id in pins
                    or current["workspace_removal_pending"] is not None
                    or current["workspace_removed"]
                ):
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
            elif item.event == "delegated_request":
                if current["phase"] != "unsubmitted" or current["manifest"] is not None:
                    raise JournalError("unexpected delegated request")
                from hedloom_exec.exchange import validate_request
                validate_request(item.data, self.identity, number)
                current["request"] = item.data
                current["phase"] = "pending"
                current["handle"] = {"workdir": item.data["workspace"]["path"]}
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
                    or (current.get("request") and current["outcome"] != "succeeded")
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
            elif item.event in ("workspace_removal_pending", "workspace_removed"):
                pending = current["workspace_removal_pending"]
                if (
                    current["phase"] != "terminal"
                    or current["workspace_removed"]
                    or any(pin.is_active and pin.try_number == number for pin in pins.values())
                ):
                    raise JournalError(
                        f"attempt {self.identity} cannot remove workspace for try {number}"
                    )
                if item.event == "workspace_removal_pending":
                    workspace = item.data.get("workspace")
                    marker = item.data.get("owner_marker")
                    if (
                        pending is not None
                        or current["outcome"] == "unreconciled"
                        or not isinstance(workspace, str) or not Path(workspace).is_absolute()
                        or not isinstance(marker, str)
                        or re.fullmatch(r"\.hedloom-workspace-[0-9a-f]{32}", marker) is None
                        or type(item.data.get("keep_logs")) is not bool
                        or type(item.data.get("would_recompute")) is not bool
                        or not isinstance(item.data.get("rule"), str) or not item.data["rule"]
                        or type(item.data.get("bytes")) is not int or item.data["bytes"] < 0
                    ):
                        raise JournalError(
                            f"attempt {self.identity} has invalid workspace removal for try {number}"
                        )
                    current["workspace_removal_pending"] = item.data
                else:
                    # Completed removal rows predate the pending protocol.
                    if pending is not None and item.data != pending:
                        raise JournalError(
                            f"attempt {self.identity} removal evidence changed for try {number}"
                        )
                    current["workspace_removal_pending"] = None
                    current["workspace_removed"] = True
                current["reuse_withdrawn"] = True
                if reuse_try == number:
                    reuse_try = None
            elif item.event == "observed":
                current["observations"].append(
                    {key: value for key, value in item.data.items() if key != "try"}
                )
            elif item.event == "terminal":
                outcome = item.data.get("outcome")
                manifest = item.data.get("manifest")
                if (
                    current["manifest"] is not None
                    or not isinstance(outcome, str)
                    or outcome not in TERMINAL_OUTCOMES
                    or item.data.get("promote") is not (outcome == "succeeded")
                    or not isinstance(manifest, dict)
                    or manifest.get("attempt") != self.identity
                    or type(manifest.get("try")) is not int
                    or manifest["try"] != number
                    or manifest.get("outcome") != outcome
                    or not isinstance(manifest.get("published_at"), str)
                    or not isinstance(manifest.get("result"), dict)
                ):
                    raise JournalError(
                        f"attempt {self.identity} has invalid terminal evidence for try {number}"
                    )
                if current.get("request"):
                    result = manifest["result"]
                    if (result.get("request_id") != current["request"]["declaration"]["request_id"]
                            or outcome not in {"cancelled", "succeeded"}):
                        raise JournalError("terminal evidence does not match the delegated request")
                current["phase"] = "terminal"
                current["outcome"] = outcome
                current["manifest"] = manifest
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

    def withdraw_reuse(self, try_number: int) -> AttemptState:
        """Permanently disqualify a terminal try while holding the claim."""

        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot withdraw reuse without its claim"
            )
        state = self.fold()
        selected = state.try_at(try_number)
        if selected is None or not selected.is_terminal:
            raise JournalError(
                f"attempt {self.identity} try {try_number} is not terminal"
            )
        if selected.reuse_withdrawn:
            return state
        self.append("reuse_withdrawn", **{"try": try_number})
        return self.fold()

    def publish_terminal(
        self, *, try_number: int, outcome: str, manifest: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        """Commit the manifest, terminal outcome, and promotion in one event."""

        if not self._claim_held:
            raise ClaimNotHeld(
                f"attempt {self.identity} cannot publish without its claim"
            )
        if outcome not in TERMINAL_OUTCOMES:
            raise JournalError(f"unknown terminal outcome {outcome!r}")
        state = self.fold()
        selected = state.try_at(try_number)
        if state.current_try != try_number or selected is None or selected.is_terminal:
            raise JournalError(
                f"attempt {self.identity} try {try_number} is not the active try"
            )
        document = {
            "attempt": self.identity,
            "try": try_number,
            "outcome": outcome,
            "published_at": _now(),
            "result": dict(manifest),
        }
        self.append(
            "terminal",
            **{
                "try": try_number,
                "outcome": outcome,
                "manifest": document,
                "promote": outcome == "succeeded",
            },
        )
        return document

    def read_manifest(
        self, try_number: int | None = None
    ) -> Mapping[str, Any] | None:
        """Read one try manifest, or the committed reuse candidate by default."""

        state = self.fold() if self._claim_held else self.snapshot()[0]
        if try_number is None:
            return state.reuse_manifest
        selected = state.try_at(try_number)
        return selected.manifest if selected is not None else None
