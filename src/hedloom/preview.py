"""Read-only reuse evidence for identities that a Study can already determine."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from stat import S_ISDIR, S_ISREG
from typing import TYPE_CHECKING, Any, Literal

from hedloom.addresses import display_address, invocation_addresses
from hedloom_exec.artifacts import artifact_accessible
from hedloom_exec.attempt import is_reusable
from hedloom_exec.identity import attempt_identity, try_name
from hedloom_exec.journal import AttemptJournal, JournalError
from hedloom_exec.planned import (
    PlanDerivationError,
    finalize_invocation,
    prepare_invocations,
    producer_output_identities,
)
from hedloom_run.site import Site

if TYPE_CHECKING:
    from hedloom.study import Study

__all__ = ["InvocationPreview", "StudyPreview"]

PreviewStatus = Literal["reusable", "no_evidence", "unresolved"]


@dataclass(frozen=True, slots=True)
class InvocationPreview:
    """Reuse evidence for one planned invocation."""

    invocation_id: str
    address: str | None
    operation: str
    placement: str | None
    status: PreviewStatus
    reason: str
    detail: str
    input_digest: str | None = None
    record: str | None = None
    try_number: int | None = None


@dataclass(frozen=True, slots=True)
class StudyPreview:
    """A read-only snapshot of invocation reuse evidence."""

    study_name: str
    invocations: tuple[InvocationPreview, ...]

    def summary(self) -> str:
        """Render counts and evidence for invocations in dependency order."""
        counts = Counter(item.status for item in self.invocations)
        totals = ", ".join(
            f"{counts[status]} {status}" for status in ("reusable", "no_evidence", "unresolved")
        )
        lines = [f"Reuse evidence for study {self.study_name} ({totals})"]
        for item in self.invocations:
            reference = f" ({item.record}#{item.try_number})" if item.try_number is not None else ""
            lines.append(
                f"  {item.address or item.invocation_id}  {item.status}{reference}"
                f"  {item.reason}  {item.detail}"
            )
        return "\n".join(lines)


def preview_study(subject: Study, site: Site) -> StudyPreview:
    document = subject.document
    try:
        addresses = invocation_addresses(document)
    except (ValueError, KeyError):
        addresses = {}
    counts = Counter(addresses.values())
    records_root = Path(site.records_dir)
    work_root = Path(site.work_dir) if site.work_dir is not None else records_root
    produced: dict[tuple[str, str], dict[str, str]] = {}
    rows = []
    for spec in prepare_invocations(document):
        parts = addresses.get(spec.invocation_id)
        placement = spec.policy["name"] if spec.policy is not None else None
        row = InvocationPreview(
            spec.invocation_id, display_address(parts) if parts else None,
            spec.operation, placement, "unresolved", "ambiguous_address",
            "The Plan does not identify a unique authored invocation address.",
        )
        if counts[parts] != 1:
            rows.append(row)
            continue
        if spec.delegated:
            names = ", ".join(display_address(addresses[dep]) for dep in spec.depends_on)
            rows.append(replace(row, reason="external_submission",
                                detail="Delegated external submission" + (f" after {names}" if names else "")
                                + ". Selection requires the bound revisions."))
            continue
        if spec.execution == "each_submission":
            rows.append(replace(
                row, reason="fresh_execution",
                detail="Its computation identity requires a new submission identifier.",
            ))
            continue
        if (
            spec.operation not in subject.implementations
            or not spec.bundle.get("implementation", {}).get("fingerprint")
        ):
            rows.append(replace(
                row, reason="opaque_implementation",
                detail="The Plan and Study lack a bound, fingerprinted implementation.",
            ))
            continue
        if _has_source_inputs(spec.bundle["inputs"]):
            rows.append(replace(
                row, reason="source_identity_required",
                detail="Its computation identity requires fingerprinting an external source.",
            ))
            continue
        try:
            item = finalize_invocation(spec, produced)
        except PlanDerivationError:
            rows.append(replace(
                row, reason="upstream_identity_required",
                detail="An upstream artifact identity is unavailable from the Plan.",
            ))
            continue
        if placement not in site.placements:
            rows.append(replace(
                row, reason="placement_unavailable",
                detail="The Site has no declared capacity for this placement.",
            ))
            continue
        produced.update(producer_output_identities(item))
        record = attempt_identity(computation_digest=item.input_digest).rendered
        rows.append(_reuse_evidence(
            replace(row, input_digest=item.input_digest, record=record),
            AttemptJournal(records_root, record), work_root, item.output_names,
        ))
    return StudyPreview(subject.name, tuple(rows))


def _has_source_inputs(inputs: Mapping[str, object]) -> bool:
    return any(
        isinstance(reference, str) and reference.startswith("source:")
        for value in inputs.values()
        for reference in (value if isinstance(value, list) else (value,))
    )


class _OpaquePath(ValueError):
    """An evidence path is outside the configured roots or has an opaque shape."""


def _plain(path: Path, root: Path, *, directory: bool = False) -> bool:
    """Check each in-root component without reading through aliases or special files."""
    try:
        relative = path.relative_to(root)
    except ValueError as error:
        raise _OpaquePath("A recorded path is outside its configured storage root.") from error
    if not relative.parts or ".." in relative.parts:
        raise _OpaquePath("A recorded path does not identify a storage entry.")
    if root.resolve() != root:
        raise _OpaquePath("A configured storage root now resolves through an alias.")
    cursor = root
    for part in relative.parts:
        cursor /= part
        try:
            mode = cursor.lstat().st_mode
        except FileNotFoundError:
            return False
        expected = S_ISDIR if cursor != path or directory else S_ISREG
        if not expected(mode):
            raise _OpaquePath("A recorded path is a link or has an unexpected filesystem type.")
    return True


def _reuse_evidence(
    row: InvocationPreview, journal: AttemptJournal, work_root: Path,
    output_names: tuple[str, ...],
) -> InvocationPreview:
    try:
        log_exists = _plain(journal.log_path, journal.root)
        state, diagnostics = journal.snapshot()
        if diagnostics:
            raise JournalError("The record has an incomplete journal entry.")
        if not log_exists and not state.events:
            return replace(
                row, status="no_evidence", reason="record_missing",
                detail="The Site has no record for this computation.",
            )
        current = state.current
        if current is not None and not current.is_terminal:
            return replace(
                row, reason="attempt_unsettled",
                detail="The current attempt is unsettled.",
            )
        if state.reuse_try is None:
            return replace(
                row, status="no_evidence", reason="candidate_missing",
                detail="The record has no committed reuse candidate.",
            )
        created = [event for event in state.events if event.event == "created"]
        if len(created) != 1 or created[0].data.get("input_digest") != row.input_digest:
            raise JournalError("The record does not confirm the planned computation digest.")
        manifest = state.reuse_manifest
        if manifest is None or not is_reusable(state, manifest):
            raise JournalError("The committed candidate is ineligible for reuse.")
        row = replace(row, try_number=state.reuse_try)
        artifacts = manifest["result"].get("artifacts", ())
        if not isinstance(artifacts, (list, tuple)) or any(
            not isinstance(item, Mapping) for item in artifacts
        ):
            raise JournalError("The candidate has invalid artifact evidence.")
        if manifest["outcome"] == "succeeded" and {
            item["name"] for item in artifacts
        } != set(output_names):
            raise JournalError("The candidate does not report the Plan's declared outputs.")
        address_problem = _artifact_problem(artifacts, work_root, journal.identity, state.reuse_try)
        if address_problem is not None:
            reason, detail = address_problem
            return replace(row, reason=reason, detail=detail)
        return replace(
            row, status="reusable", reason="candidate_available",
            detail=f"A recorded {manifest['outcome']} outcome is eligible for reuse.",
        )
    except _OpaquePath as error:
        return replace(row, reason="opaque_path", detail=str(error))
    except (OSError, RuntimeError, KeyError, TypeError, ValueError) as error:
        return replace(row, reason="record_unverified", detail=str(error))


def _artifact_problem(
    artifacts: Sequence[Mapping[str, Any]], work_root: Path, record: str, number: int,
) -> tuple[str, str] | None:
    workspace = work_root / try_name(record, number)
    for artifact in artifacts:
        address = artifact.get("address")
        kind = artifact["kind"]
        if address is None and kind in ("value", "stream"):
            continue
        if kind not in ("file", "directory"):
            raise JournalError("A recorded output has an invalid artifact kind or address.")
        if not isinstance(address, str) or not address:
            raise JournalError("A recorded filesystem output has no address.")
        if artifact.get("ownership") != "workspace":
            return "opaque_path", "The candidate has a borrowed or unowned output path."
        path = Path(address)
        if not path.is_relative_to(workspace) or path == workspace:
            return "opaque_path", "A recorded output is outside the configured attempt workspace."
        if not _plain(path, work_root, directory=kind == "directory"):
            return "artifact_unavailable", "A recorded output is missing."
        if not artifact_accessible(artifact):
            return "artifact_unavailable", "A recorded output is inaccessible."
    return None
