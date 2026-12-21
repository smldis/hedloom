"""Read-only revision protection derived from complete consumer history."""

from collections import defaultdict
from dataclasses import dataclass
from os import PathLike
from pathlib import Path
from typing import TypeAlias

from hedloom.addresses import invocation_addresses
from hedloom.history import (
    HistoryError,
    parse_run_id,
    read_accepted_runs,
    read_events,
    read_json,
    read_plan,
    selection_documents,
    slot,
    validate_history_domain,
)
from hedloom_exec.identity import try_name
from hedloom_exec.journal import AttemptJournal, JournalError
from hedloom_flow.model import LineagePath, normalize_lineage_path

Selection: TypeAlias = tuple[str, int]
Generation: TypeAlias = tuple[str, int, str]
Lineage: TypeAlias = tuple[str, LineagePath]

_SELECTED = {"claimed", "attached", "reused"}
_UNSELECTED = {"refused", "skipped", "withdrawn"}


@dataclass(frozen=True, slots=True)
class RevisionProjection:
    """Protected attempts and verified terminal selections."""

    protected: frozenset[Selection]
    covered: frozenset[Selection]
    covered_generations: frozenset[Generation] = frozenset()


def protected_revisions(
    runs_dir: str | PathLike[str] | None,
    records_dir: str | PathLike[str],
    work_dir: str | PathLike[str] | None,
    keep_latest: int,
) -> frozenset[Selection]:
    """Return attempts protected by revision retention."""
    return revision_projection(runs_dir, records_dir, work_dir, keep_latest).protected


def revision_projection(
    runs_dir: str | PathLike[str] | None,
    records_dir: str | PathLike[str],
    work_dir: str | PathLike[str] | None,
    keep_latest: int,
) -> RevisionProjection:
    """Project protection and complete selection coverage for distinct revisions.

    Positive retention requires a verified history domain and complete,
    settled consumer history. Ambiguous authored paths keep every selection.
    Callers that use this result to remove payloads must establish quiescence.
    """
    if type(keep_latest) is not int or keep_latest < 0:
        raise HistoryError("keep_latest must be a non-negative integer")
    if keep_latest == 0:
        return RevisionProjection(frozenset(), frozenset())
    if runs_dir is None:
        raise HistoryError("revision retention requires a runs_dir")

    runs_root = Path(runs_dir).resolve()
    records_root = Path(records_dir).resolve()
    work_root = records_root if work_dir is None else Path(work_dir).resolve()
    validate_history_domain(records_root, runs_root, work_dir)
    accepted = read_accepted_runs(runs_root)
    if not accepted:
        raise HistoryError("revision retention requires accepted run history")

    protected: set[Selection] = set()
    by_lineage: dict[Lineage, list[Selection]] = defaultdict(list)
    ambiguous: set[Lineage] = set()
    references: set[Selection] = set()
    generations: dict[Selection, set[str]] = defaultdict(set)
    withdrawn: set[Selection] = set()
    for _, run_id in accepted:
        try:
            selections, shared = _run_selections(runs_root / run_id, records_root, work_root)
        except (OSError, KeyError, TypeError, ValueError, RecursionError) as error:
            raise HistoryError(f"cannot verify revision coverage for run {run_id}: {error}") from error
        withdrawn.update(shared)
        seen = set()
        for lineage, selection, started_at in selections:
            references.add(selection)
            if started_at is not None:
                generations[selection].add(started_at)
            if lineage is None:
                protected.add(selection)
                continue
            if lineage in seen:
                ambiguous.add(lineage)
            seen.add(lineage)
            by_lineage[lineage].append(selection)

    if withdrawn - references:
        raise HistoryError("withdrawn shared execution lacks another consumer's selection")
    unselected, covered, covered_generations = _verify_attempt_evidence(records_root, references, generations)
    protected.update(unselected)
    if accepted != read_accepted_runs(runs_root):
        raise HistoryError("run acceptance changed while verifying revision coverage")
    validate_history_domain(records_root, runs_root, work_dir)
    for lineage, selections in by_lineage.items():
        if lineage in ambiguous:
            protected.update(selections)
            continue
        latest: dict[str, Selection] = {}
        for record, number in reversed(selections):
            latest.setdefault(record, (record, number))
            if len(latest) == keep_latest:
                break
        protected.update(latest.values())
    return RevisionProjection(
        frozenset(protected), frozenset(covered), frozenset(covered_generations),
    )


def _run_selections(
    directory: Path, records_root: Path, work_root: Path,
) -> tuple[list[tuple[Lineage | None, Selection, str | None]], set[Selection]]:
    header = read_json(directory / "run.json")
    if parse_run_id(directory.name) != (header["name"], header["occurrence"]):
        raise HistoryError("run header does not match its saved address")
    saved_records = Path(header["records_dir"])
    saved_work = saved_records if header["work_dir"] is None else Path(header["work_dir"])
    if (saved_records, saved_work) != (records_root, work_root):
        raise HistoryError("run storage roots do not match the requested history domain")
    study = header["study_name"]
    if not isinstance(study, str) or not study or study != study.strip():
        raise HistoryError("invalid study definition name")

    document = read_plan(directory / "plan.json")
    invocations = document["invocations"]
    addresses = invocation_addresses(document)
    saved_addresses = read_json(directory / "addresses.json")["addresses"]
    if len(addresses) != len(invocations) or addresses != {
        identifier: tuple(parts) for identifier, parts in saved_addresses.items()
    }:
        raise HistoryError("invocation addresses do not match the saved Plan")
    lineage = _lineages(study, invocations, document["boundaries"])
    outcomes = _outcomes(directory, addresses)

    selections = []
    withdrawn = set()
    for invocation in invocations:
        identifier = invocation["id"]
        outcome = outcomes[identifier]
        if outcome["operation"] != invocation["operation"]["name"]:
            raise HistoryError(f"outcome operation does not match the Plan for {identifier}")
        selection, binding, link = selection_documents(directory, identifier)
        if link:
            dispatch_root = directory.parent / "_meta" / "executions"
            if Path(link["location"]).resolve().parent != dispatch_root:
                raise HistoryError(f"execution binding is outside the history domain for {identifier}")
        disposition = outcome["disposition"]
        if disposition not in _SELECTED | _UNSELECTED:
            raise HistoryError(f"unknown disposition for {identifier}")
        reported = outcome["record"], outcome["try_number"]
        if reported == (None, None):
            if disposition in _SELECTED or outcome["outcome"] == "succeeded":
                raise HistoryError(f"selected disposition is missing a reference for {identifier}")
            if selection:
                if disposition != "withdrawn":
                    raise HistoryError(f"unreported selection for {identifier}")
                withdrawn.add(_reference(selection))
            continue
        if (
            disposition == "skipped" or not selection
            or outcome.get("reference_provenance") != "live-selection"
            or _reference(selection) != _reference(outcome)
        ):
            raise HistoryError(f"missing or conflicting exact selection for {identifier}")
        if outcome.get("request_id") != binding.get("request_id"):
            raise HistoryError(f"request conflicts with selection for {identifier}")
        if disposition == "withdrawn" and not outcome.get("request_id"):
            raise HistoryError(f"withdrawn consumer has no request for {identifier}")
        pair = _reference(selection)
        if binding and _reference(binding) != pair:
            raise HistoryError(f"workspace binding conflicts with selection for {identifier}")
        started_at = outcome.get("try_started_at")
        if started_at is not None and not isinstance(started_at, str):
            raise HistoryError(f"invalid selected try generation for {identifier}")
        selections.append((lineage[identifier], pair, started_at))
    return selections, withdrawn


def _reference(document: dict) -> Selection:
    record, number = document["record"], document["try_number"]
    try_name(record, number)
    return record, number


def _outcomes(directory: Path, addresses: dict) -> dict[str, dict]:
    events, diagnostics = read_events(directory / "events.jsonl")
    if diagnostics or not events or events[0]["event"] != "run_started":
        raise HistoryError("incomplete run history")
    if (directory / "persistence.json").exists():
        raise HistoryError("degraded run history")
    final = events[-1]["data"]
    if (
        events[-1]["event"] != "run_finished"
        or final.get("history_status") != "complete"
        or final.get("state") not in {"SUCCEEDED", "FAILED", "STOPPED"}
        or final.get("errors") != []
    ):
        raise HistoryError("run history is not durably settled")
    outcomes = {}
    prepared = False
    for entry in events[1:-1]:
        event = entry["event"]
        if event == "run_prepared" and not prepared and not outcomes:
            prepared = True
            continue
        if event != "invocation_outcome":
            raise HistoryError("unexpected event before run completion")
        outcome = entry["data"]
        if outcome["record"] is not None and not prepared:
            raise HistoryError("selected invocation has no durable preparation event")
        identifier = outcome["invocation_id"]
        if identifier in outcomes or outcome.get("observation_errors") != []:
            raise HistoryError(f"duplicate or degraded invocation reporting for {identifier}")
        outcomes[identifier] = outcome
    if outcomes.keys() != addresses.keys():
        raise HistoryError("run history lacks complete invocation accounting")
    selections_dir = directory / "selections"
    saved_slots = {child.name for child in selections_dir.iterdir()} if selections_dir.exists() else set()
    if saved_slots != {slot(identifier) for identifier in addresses}:
        raise HistoryError("selection directories do not match the saved Plan")
    return outcomes


def _lineages(study: str, invocations: list, boundaries: list) -> dict[str, Lineage | None]:
    by_id = {boundary["id"]: boundary for boundary in boundaries}
    if len(by_id) != len(boundaries):
        raise HistoryError("duplicate Plan flow boundaries")
    paths: dict[str | None, LineagePath | None] = {None: ()}

    def boundary_path(identifier: str | None) -> LineagePath | None:
        if identifier not in paths:
            boundary = by_id[identifier]
            paths[identifier] = _join_lineage(
                boundary_path(boundary["parent_id"]), boundary, "flow",
            )
        return paths[identifier]

    lineages = {}
    for node in invocations:
        parent = boundary_path(node["boundary_id"])
        path = _join_lineage(parent, node, "invocation")
        lineages[node["id"]] = (study, path) if path is not None else None
    return lineages


def _join_lineage(parent: LineagePath | None, node: dict, kind: str) -> LineagePath | None:
    local = node.get("lineage")
    if local is None:
        return None
    local = normalize_lineage_path(local, kind=kind, authored_key=node["authored_key"])
    return None if parent is None else (*parent, *local)


def _verify_attempt_evidence(
    records_root: Path, references: set[Selection],
    generations: dict[Selection, set[str]],
) -> tuple[set[Selection], set[Selection], set[Generation]]:
    """Find unselected attempts and verify the terminal evidence of selections."""
    by_record: dict[str, set[int]] = defaultdict(set)
    for record, number in references:
        by_record[record].add(number)
    unselected = set()
    covered = set()
    covered_generations = set()
    try:
        for journal in AttemptJournal.discover(records_root):
            record = journal.identity
            state, diagnostics = journal.snapshot()
            tries = {attempt.number: attempt for attempt in state.tries}
            numbers = by_record.pop(record, set())
            if diagnostics or numbers - tries.keys():
                raise HistoryError(f"missing or incomplete selected attempt evidence for {record}")
            for number in numbers:
                expected = generations.get((record, number))
                if expected and expected != {tries[number].started_at}:
                    raise HistoryError(f"selected try generation does not match {record}#{number}")
                if tries[number].is_terminal:
                    covered.add((record, number))
                    if expected:
                        covered_generations.add((record, number, tries[number].started_at))
            unselected.update((record, number) for number in tries.keys() - numbers)
    except (OSError, JournalError) as error:
        raise HistoryError(f"cannot verify attempt evidence in {records_root}: {error}") from error
    if by_record:
        raise HistoryError(f"missing selected attempt records: {sorted(by_record)}")
    return unselected, covered, covered_generations
