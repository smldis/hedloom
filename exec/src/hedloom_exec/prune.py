"""Read-only retention surveys over spent try workspaces.

Selection uses outcome, age, size, and any revision protection supplied by
the run-history reader. Removal preserves pinned and reusable evidence and
requires ownership of the exact attempt workspace.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Literal, Mapping
import os
import re
import shutil

from hedloom_exec.artifacts import (
    _owned_workspace_marker, _workspace_marker_is_present, workspace_path,
)
from hedloom_exec.identity import try_name
from hedloom_exec.journal import AttemptJournal, ConcurrentClaim, JournalError, TERMINAL_OUTCOMES
from hedloom_exec.reuse import AttemptRecord

__all__ = [
    "Candidate", "RetentionError", "RetentionPolicy", "RetentionRule",
    "PruneReport", "Skip", "SkipReason", "Survey", "survey",
]


class RetentionError(ValueError):
    """A retention declaration or surveyed record cannot be read safely."""


_DURATION = re.compile(r"^(0|[1-9][0-9]*)([smhdw])$")
_DURATION_SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
_SIZE = re.compile(r"^(0|[1-9][0-9]*)(B|KiB|MiB|GiB|TiB)$")
_SIZE_BYTES = {"B": 1, "KiB": 1024, "MiB": 1024**2,
               "GiB": 1024**3, "TiB": 1024**4}
_RULE_KEYS = frozenset(
    {"name", "outcome", "older_than", "larger_than", "keep_logs"}
)
_POLICY_KEYS = frozenset({"floor", "rule", "automatic", "keep_latest"})
_SELECTABLE_OUTCOMES = TERMINAL_OUTCOMES - {"unreconciled"}
_LOG_NAMES = frozenset({"stdout.log", "stderr.log"})
Revision = tuple[str, int]
Generation = tuple[str, int, str]


def _duration(value: str, *, field: str) -> timedelta:
    if not isinstance(value, str) or (matched := _DURATION.fullmatch(value)) is None:
        raise RetentionError(f"{field} has malformed duration {value!r}")
    count, unit = matched.groups()
    return timedelta(seconds=int(count) * _DURATION_SECONDS[unit])


def _size(value: str, *, field: str) -> int:
    if not isinstance(value, str) or (matched := _SIZE.fullmatch(value)) is None:
        raise RetentionError(f"{field} has malformed size {value!r}")
    count, unit = matched.groups()
    return int(count) * _SIZE_BYTES[unit]


def _timestamp(value: Any, *, identity: str, try_number: int) -> datetime:
    if not isinstance(value, str):
        raise RetentionError(
            f"attempt {identity} try {try_number} has no publication timestamp"
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise RetentionError(
            f"attempt {identity} try {try_number} has malformed publication "
            f"timestamp {value!r}"
        ) from error
    if parsed.tzinfo is None:
        raise RetentionError(
            f"attempt {identity} try {try_number} has a timezone-free timestamp"
        )
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class RetentionRule:
    """One reviewable conjunction of selection conditions."""

    name: str
    outcome: tuple[str, ...] = ()
    older_than: str | None = None
    larger_than: str | None = None
    keep_logs: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise RetentionError("each retention rule needs a non-empty name")
        # A bare string is iterable, so tuple() would silently split it into
        # characters and refuse with a nonsense list of one-letter outcomes.
        # `from_toml` and the CLI both guard this; the constructor is public
        # too, and must say the same thing.
        if isinstance(self.outcome, str):
            raise RetentionError(
                f"rule {self.name!r} outcome must be a sequence of outcome "
                f"names, not the single string {self.outcome!r}"
            )
        try:
            outcomes = tuple(self.outcome)
        except TypeError as error:
            raise RetentionError(
                f"rule {self.name!r} outcome must be a sequence of outcome names"
            ) from error
        object.__setattr__(self, "outcome", outcomes)
        if "unreconciled" in outcomes:
            raise RetentionError("unreconciled tries are never selectable")
        unknown = sorted(set(outcomes) - _SELECTABLE_OUTCOMES)
        if unknown:
            raise RetentionError(
                f"rule {self.name!r} names unknown outcome(s): {', '.join(unknown)}"
            )
        if self.older_than is not None:
            _duration(self.older_than, field=f"rule {self.name!r} older_than")
        if self.larger_than is not None:
            _size(self.larger_than, field=f"rule {self.name!r} larger_than")
        if not isinstance(self.keep_logs, bool):
            raise RetentionError(f"rule {self.name!r} keep_logs must be true or false")
        if not outcomes and self.older_than is None and self.larger_than is None:
            raise RetentionError(
                f"rule {self.name!r} has no selection condition; refusing 'everything'"
            )


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    rules: tuple[RetentionRule, ...]
    floor: str = "7d"
    keep_latest: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "rules", tuple(self.rules))
        _duration(self.floor, field="retention floor")
        if type(self.keep_latest) is not int or self.keep_latest < 0:
            raise RetentionError("retention keep_latest must be a non-negative integer")
        names = [rule.name for rule in self.rules]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise RetentionError(
                f"retention rule names must be unique: {', '.join(duplicates)}"
            )

    def require_ungated_apply_supported(self) -> None:
        if self.keep_latest:
            raise RetentionError(
                "positive keep_latest requires a verified offline maintenance gate for apply"
            )

    @classmethod
    def from_toml(cls, data: Mapping[str, Any]) -> "RetentionPolicy":
        if not isinstance(data, Mapping):
            raise RetentionError("retention policy must be a mapping")
        unknown = sorted(set(data) - _POLICY_KEYS)
        if unknown:
            raise RetentionError(
                f"retention declares unknown key(s): {', '.join(unknown)}"
            )
        declarations = data.get("rule") or ()
        if not isinstance(declarations, (list, tuple)):
            raise RetentionError("retention.rule must be an array of tables")
        rules: list[RetentionRule] = []
        for index, declaration in enumerate(declarations):
            if not isinstance(declaration, Mapping):
                raise RetentionError(f"retention rule {index} must be a mapping")
            if "keep_latest" in declaration:
                raise RetentionError("move per-rule keep_latest to the retention policy")
            extra = sorted(set(declaration) - _RULE_KEYS)
            if extra:
                raise RetentionError(
                    f"retention rule {index} declares unknown key(s): {', '.join(extra)}"
                )
            values = dict(declaration)
            if "outcome" in values:
                raw = values["outcome"]
                if not isinstance(raw, (list, tuple)) or isinstance(raw, str):
                    raise RetentionError(
                        f"retention rule {index} outcome must be an array"
                    )
                values["outcome"] = tuple(raw)
            try:
                rules.append(RetentionRule(**values))
            except TypeError as error:
                raise RetentionError(
                    f"retention rule {index} is incomplete: {error}"
                ) from error
        automatic = data.get("automatic")
        if automatic is not None:
            if not isinstance(automatic, Mapping):
                raise RetentionError("retention.automatic must be a mapping")
            extra = sorted(set(automatic) - {"after_run"})
            if extra:
                raise RetentionError(
                    "retention.automatic declares unknown key(s): " + ", ".join(extra)
                )
            after_run = automatic.get("after_run", ())
            if not isinstance(after_run, (list, tuple)) or isinstance(after_run, str):
                raise RetentionError("retention.automatic.after_run must be an array")
            missing = sorted(set(after_run) - {rule.name for rule in rules})
            if missing:
                raise RetentionError(
                    "retention.automatic.after_run names unknown rule(s): "
                    + ", ".join(missing)
                )
        return cls(tuple(rules), data.get("floor", "7d"), data.get("keep_latest", 0))


@dataclass(frozen=True, slots=True)
class Candidate:
    identity: str
    try_number: int
    workspace: Path
    bytes: int
    outcome: str
    published_at: str
    rule: str
    started_at: str
    _owner_marker: Path


SkipReason = Literal[
    "pinned", "floor", "unreconciled", "contended", "reusable",
    "revision", "offline-required", "non-terminal", "outside-roots",
    "workspace-mismatch", "unverified-attempt", "changed-evidence", "no-rule",
]


@dataclass(frozen=True, slots=True)
class Skip:
    identity: str
    try_number: int | None
    reason: SkipReason
    detail: str = ""


@dataclass(frozen=True, slots=True)
class Survey:
    records_dir: Path
    work_dir: Path
    policy: RetentionPolicy
    candidates: tuple[Candidate, ...]
    skipped: tuple[Skip, ...]
    surveyed_at: str
    _protected_revisions: frozenset[Revision] = frozenset()
    _revision_coverage: frozenset[Generation] | None = None

    @property
    def freed_bytes(self) -> int:
        return sum(item.bytes for item in self.candidates)

    def summary(self) -> str:
        return (
            f"{len(self.candidates)} candidate(s), {self.freed_bytes} byte(s) "
            f"reclaimable; {len(self.skipped)} skipped"
        )

    def as_data(self) -> dict[str, Any]:
        return {
            "records_dir": str(self.records_dir), "work_dir": str(self.work_dir),
            "surveyed_at": self.surveyed_at, "freed_bytes": self.freed_bytes,
            "floor": self.policy.floor, "keep_latest": self.policy.keep_latest,
            "candidates": [
                {"identity": item.identity, "try": item.try_number,
                 "workspace": str(item.workspace), "bytes": item.bytes,
                 "outcome": item.outcome, "published_at": item.published_at,
                 "rule": item.rule}
                for item in self.candidates
            ],
            "skipped": [
                {"identity": item.identity, "try": item.try_number,
                 "reason": item.reason, "detail": item.detail}
                for item in self.skipped
            ],
        }

    def apply(
        self, *, limit_bytes: int | None = None, actor: str | None = None
    ) -> "PruneReport":
        """Apply a policy that does not require offline maintenance."""

        self.policy.require_ungated_apply_supported()
        return self._apply_under_gate(limit_bytes=limit_bytes, actor=actor)

    def _apply_under_gate(
        self, *, limit_bytes: int | None = None, actor: str | None = None
    ) -> "PruneReport":
        """Apply with verified coverage while the facade holds its gate."""

        if self.policy.keep_latest and self._revision_coverage is None:
            raise RetentionError("revision apply needs verified coverage of exact attempts")
        if limit_bytes is not None and (
            not isinstance(limit_bytes, int)
            or isinstance(limit_bytes, bool)
            or limit_bytes < 0
        ):
            raise RetentionError("limit_bytes must be a non-negative integer")
        removed: list[Candidate] = []
        skipped: list[Skip] = []
        freed = 0
        stopped = False

        for proposed in self.candidates:
            if limit_bytes is not None and freed >= limit_bytes:
                stopped = True
                break
            journal = AttemptJournal(self.records_dir, proposed.identity)
            try:
                with journal.claim(create=False):
                    refreshed = _survey_journals(
                        self.records_dir, self.work_dir, self.policy, (journal,),
                        protected_revisions=self._protected_revisions,
                        revision_coverage=self._revision_coverage,
                    )
                    current = next(
                        (item for item in refreshed.candidates
                         if item.identity == proposed.identity
                         and item.try_number == proposed.try_number),
                        None,
                    )
                    if current is None:
                        reason = next(
                            (item for item in refreshed.skipped
                             if item.identity == proposed.identity
                             and item.try_number == proposed.try_number),
                            Skip(proposed.identity, proposed.try_number, "no-rule",
                                 "candidate no longer satisfies policy"),
                        )
                        skipped.append(reason)
                        continue

                    if (
                        current.started_at != proposed.started_at
                        or current.published_at != proposed.published_at
                        or current.outcome != proposed.outcome
                        or current.rule != proposed.rule
                        or current._owner_marker != proposed._owner_marker
                    ):
                        skipped.append(Skip(proposed.identity, proposed.try_number, "changed-evidence"))
                        continue

                    already_recorded = any(
                        event.event == "workspace_removed"
                        and event.data.get("try") == current.try_number
                        for event in journal.events()
                    )
                    if not already_recorded:
                        data: dict[str, Any] = {
                            "try": current.try_number,
                            "workspace": str(current.workspace),
                            "bytes": current.bytes,
                            "rule": current.rule,
                        }
                        if actor is not None:
                            data["actor"] = actor
                        journal.append("workspace_removed", **data)
                    rule = next(
                        item for item in self.policy.rules if item.name == current.rule
                    )
                    if not _remove_workspace(
                        current.workspace, keep_logs=rule.keep_logs,
                        owner_marker=current._owner_marker,
                    ):
                        skipped.append(Skip(proposed.identity, proposed.try_number, "workspace-mismatch"))
                        continue
                    removed.append(current)
                    freed += current.bytes
            except ConcurrentClaim:
                skipped.append(
                    Skip(proposed.identity, proposed.try_number, "contended")
                )
            except JournalError as error:
                skipped.append(Skip(
                    proposed.identity, proposed.try_number, "changed-evidence", str(error),
                ))

        return PruneReport(
            tuple(removed), tuple(skipped), freed, stopped,
            datetime.now(timezone.utc).isoformat(timespec="microseconds"),
        )


@dataclass(frozen=True, slots=True)
class PruneReport:
    removed: tuple[Candidate, ...]
    skipped: tuple[Skip, ...]
    freed_bytes: int
    stopped_at_limit: bool
    applied_at: str


def _within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _workspace_bytes(workspace: Path, *, keep_logs: bool, owner_marker: Path) -> int:
    if not workspace.exists():
        return 0
    total = 0
    for directory, directories, filenames in os.walk(workspace, followlinks=False):
        base = Path(directory)
        for name in list(directories):
            child = base / name
            if child.is_symlink():
                total += child.lstat().st_size
                directories.remove(name)
        for name in filenames:
            child = base / name
            if keep_logs and child.parent == workspace and _kept_workspace_file(child, owner_marker):
                continue
            total += child.lstat().st_size
    return total


def _kept_workspace_file(child: Path, owner_marker: Path) -> bool:
    return (
        (child.name in _LOG_NAMES or child == owner_marker)
        and not child.is_symlink() and child.is_file()
    )


def _remove_workspace(workspace: Path, *, keep_logs: bool, owner_marker: Path) -> bool:
    """Remove only the surveyed try payload, optionally preserving diagnostics."""

    if not _workspace_marker_is_present(workspace, owner_marker):
        return False
    if not keep_logs:
        shutil.rmtree(workspace)
        return True
    for child in workspace.iterdir():
        if _kept_workspace_file(child, owner_marker):
            continue
        if child.is_dir() and not child.is_symlink():
            shutil.rmtree(child)
        else:
            child.unlink()
    return True


def _validate_artifact_kinds(
    manifest: Mapping[str, Any], *, identity: str, try_number: int
) -> None:
    result = manifest.get("result") or {}
    artifacts = result.get("artifacts") or () if isinstance(result, Mapping) else ()
    for artifact in artifacts:
        if not isinstance(artifact, Mapping) or artifact.get("kind") not in {
            "file", "directory", "stream", "value"
        }:
            kind = artifact.get("kind") if isinstance(artifact, Mapping) else None
            raise RetentionError(
                f"attempt {identity} try {try_number} has artifact kind {kind!r}; "
                "a size rule cannot determine what to measure"
            )


def _is_pinned(state: Any, try_number: int) -> bool:
    return any(
        getattr(pin, "try_number", None) == try_number
        and getattr(pin, "is_active", False)
        for pin in getattr(state, "pins", ())
    )


def survey(
    records_dir: str | os.PathLike[str], policy: RetentionPolicy, *,
    work_dir: str | os.PathLike[str] | None = None,
    records: Iterable[AttemptRecord] | None = None,
    protected_revisions: frozenset[Revision] | None = None,
    revision_coverage: frozenset[Generation] | None = None,
) -> Survey:
    """Classify every try without creating or changing anything."""

    if policy.keep_latest and (protected_revisions is None or revision_coverage is None):
        raise RetentionError("positive keep_latest requires verified run-history coverage")
    records_dir = Path(records_dir)
    work_root = Path(work_dir) if work_dir is not None else records_dir
    if records is None:
        journals = AttemptJournal.discover(records_dir) if records_dir.is_dir() else ()
    else:
        journals = (AttemptJournal(records_dir, record.identity) for record in records)
    return _survey_journals(
        records_dir, work_root, policy, journals,
        protected_revisions=frozenset(protected_revisions or ()),
        revision_coverage=frozenset(revision_coverage) if revision_coverage is not None else None,
    )


def _survey_journals(
    records_dir: Path, work_root: Path, policy: RetentionPolicy,
    journals: Iterable[AttemptJournal],
    *, protected_revisions: frozenset[Revision],
    revision_coverage: frozenset[Generation] | None,
) -> Survey:
    now = datetime.now(timezone.utc)
    floor = _duration(policy.floor, field="retention floor")
    candidates: list[Candidate] = []
    skipped: list[Skip] = []

    for journal in journals:
        identity = journal.identity
        state = journal.fold()
        if not state.tries:
            skipped.append(Skip(identity, None, "non-terminal", "no try"))
            continue
        intents = {
            event.data["try"]: event.data.get("workspace")
            for event in state.events if event.event == "submit_intent"
        }
        removal_attempts = {
            event.data["try"] for event in state.events if event.event == "workspace_removed"
        }

        for item in state.tries:
            number = item.number
            if not item.is_terminal:
                skipped.append(Skip(identity, number, "non-terminal"))
                continue
            if item.outcome == "unreconciled":
                skipped.append(Skip(identity, number, "unreconciled"))
                continue
            if number == state.reuse_try:
                skipped.append(Skip(identity, number, "reusable"))
                continue
            if _is_pinned(state, number):
                skipped.append(Skip(identity, number, "pinned"))
                continue
            if item.outcome == "succeeded":
                skipped.append(Skip(
                    identity, number, "offline-required",
                    "successful workspace removal is unavailable",
                ))
                continue
            if (identity, number) in protected_revisions:
                skipped.append(Skip(identity, number, "revision"))
                continue
            started_at = item.started_at
            if not started_at or (
                revision_coverage is not None
                and (identity, number, started_at) not in revision_coverage
            ):
                skipped.append(Skip(
                    identity, number, "unverified-attempt",
                    "no verified terminal attempt generation",
                ))
                continue
            manifest = item.manifest
            assert manifest is not None  # The fold validates every terminal manifest.
            published_at = manifest.get("published_at")
            published = _timestamp(
                published_at, identity=identity, try_number=number
            )
            if now - published < floor:
                skipped.append(Skip(identity, number, "floor"))
                continue

            workspace = workspace_path(work_root, try_name(identity, number))
            if (workspace.is_symlink()
                    or not _within(workspace.absolute(), work_root.absolute())
                    or not _within(workspace.resolve(strict=False),
                                   work_root.resolve(strict=False))):
                skipped.append(Skip(identity, number, "outside-roots"))
                continue
            if not workspace.is_dir():
                skipped.append(
                    Skip(identity, number, "no-rule", "workspace is missing")
                )
                continue
            receipt = (item.handle or {}).get("workdir", str(workspace))
            marker = _owned_workspace_marker(workspace, intents.get(number))
            if (
                marker is None
                or not isinstance(receipt, str)
                or Path(receipt).absolute() != workspace.absolute()
            ):
                skipped.append(Skip(
                    identity, number, "workspace-mismatch",
                    "workspace path or owner marker differs from submission evidence",
                ))
                continue
            selected: Candidate | None = None
            for rule in policy.rules:
                if rule.outcome and item.outcome not in rule.outcome:
                    continue
                if rule.older_than is not None and now - published < _duration(
                    rule.older_than, field=f"rule {rule.name!r} older_than"
                ):
                    continue
                if rule.larger_than is not None:
                    _validate_artifact_kinds(
                        manifest, identity=identity, try_number=number
                    )
                measured = _workspace_bytes(
                    workspace, keep_logs=rule.keep_logs, owner_marker=marker,
                )
                if rule.larger_than is not None and measured < _size(
                    rule.larger_than, field=f"rule {rule.name!r} larger_than"
                ):
                    continue
                if rule.keep_logs and number in removal_attempts and all(
                    _kept_workspace_file(child, marker) for child in workspace.iterdir()
                ):
                    break
                selected = Candidate(
                    identity, number, workspace, measured, item.outcome or "",
                    str(published_at), rule.name, started_at, marker,
                )
                break
            if selected is None:
                skipped.append(Skip(identity, number, "no-rule"))
            else:
                candidates.append(selected)

    return Survey(
        records_dir, work_root, policy, tuple(candidates), tuple(skipped),
        now.isoformat(timespec="microseconds"), protected_revisions, revision_coverage,
    )
