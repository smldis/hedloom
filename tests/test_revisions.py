"""Revision protection reads complete selections from real submitted studies."""

import json
from pathlib import Path
import shutil
import time

import pytest

from hedloom import Reproducibility, Site, flow, operation, parameter, returned, run_study, runtime, study, sweep
from hedloom.history import HistoryError, read_accepted_runs, slot
from hedloom.revisions import protected_revisions, revision_projection
from hedloom_exec.identity import attempt_identity
from hedloom_exec.journal import AttemptJournal

DISABLED = Reproducibility(enabled=False)


@operation(config={"value": parameter(int)}, outputs={"value": returned()})
def revision_value(*, value):
    if value < 0:
        raise ValueError(f"negative value {value}")
    return {"value": value}


@operation(config={"value": parameter(int), "release": parameter(str)}, outputs={"value": returned()})
def controlled_revision(*, value, release):
    if value == 1:
        deadline = time.monotonic() + 15
        while not Path(release).is_file():
            if time.monotonic() >= deadline:
                raise TimeoutError("older revision did not receive its release marker")
            time.sleep(.01)
    return {"value": value}


@study
def revision_subject(value):
    return revision_value.named("revision_value.1")(value=value)


@study
def unordered_completion(value, release):
    return controlled_revision.named("work")(value=value, release=release)


@study
def automatic_subject(value):
    return revision_value(value=value)


@flow
def revision_flow(value):
    return revision_value.named("solve/a")(value=value)


@study
def scoped_points(points, *, scope="scope/a"):
    for key, value in sweep(points, key=lambda point: point[0], scope=scope):
        revision_flow.named(f"setup:{key}")(value)


@study
def automatic_boundary(value):
    return revision_flow(value)


def selected(run, address="revision_value.1"):
    invocation = run[address]
    return invocation.record, invocation.try_number


def run(subject, site, name="revision"):
    return run_study(subject, site=site, name=name, reproducibility=DISABLED)


def protected(site, keep_latest):
    return protected_revisions(site.runs_dir, site.records_dir, site.work_dir, keep_latest)


def test_latest_distinct_revisions_follow_acceptance_and_reuse(tmp_path):
    site = Site.local(tmp_path)
    a = run(revision_subject(1), site, name="first")
    b = run(revision_subject(2), site, name="second")
    a_again = run(revision_subject(1), site, name="after-edit")

    assert a_again["revision_value.1"].reused
    assert selected(a) == selected(a_again) != selected(b)
    assert protected(site, 1) == {selected(a)}
    assert protected(site, 2) == {selected(a), selected(b)}


def test_acceptance_order_wins_when_the_older_run_finishes_last(tmp_path):
    site = Site(
        records_dir=str(tmp_path / "records"),
        work_dir=str(tmp_path / "work"),
        runs_dir=str(tmp_path / "runs"),
        placements={"local": 2},
    )
    release = tmp_path / "release"
    with runtime(site) as owner:
        older = owner.submit(unordered_completion(1, str(release)), name="older", reproducibility=DISABLED)
        older.accepted(timeout=10)
        try:
            newer = owner.submit(unordered_completion(2, str(release)), name="newer", reproducibility=DISABLED)
            newer_result = newer.result(timeout=10)
            assert older.result_if_done() is None
            with pytest.raises(HistoryError, match="not durably settled"):
                protected(site, 1)
        finally:
            release.touch()
        older_result = older.result(timeout=10)

    assert selected(older_result, "work") != selected(newer_result, "work")
    assert protected(site, 1) == {selected(newer_result, "work")}


def test_repeated_failed_attempts_share_one_revision_and_use_latest_selection(tmp_path):
    site = Site.local(tmp_path)
    success = run(revision_subject(3), site)
    first_failure = run(revision_subject(-1), site)
    next_failure = run(revision_subject(-1), site)

    assert first_failure.state == next_failure.state == "FAILED"
    original, retry = selected(first_failure), selected(next_failure)
    assert original[0] == retry[0] and original[1] < retry[1]
    assert protected(site, 1) == {retry}
    assert protected(site, 2) == {retry, selected(success)}


def test_sweep_points_and_typed_segments_survive_reordering(tmp_path):
    site = Site.local(tmp_path)
    first_plan = scoped_points([("a:b", 11), ("b/a", 21)])
    first = run(first_plan, site)
    edited = run(scoped_points([("b/a", 21), ("a:b", 12)]), site)

    boundary = next(
        row for row in first_plan.document["boundaries"] if row["authored_key"] == "setup:a:b"
    )
    assert boundary["lineage"] == [["sweep", "scope/a"], ["point", "a:b"], ["flow", "setup:a:b"]]
    assert all(
        row["lineage"] == [["invocation", "solve/a"]] for row in first_plan.document["invocations"]
    )
    assert edited["setup:b%2Fa/solve%2Fa"].reused
    assert protected(site, 1) == {
        selected(edited, "setup:a:b/solve%2Fa"),
        selected(first, "setup:b%2Fa/solve%2Fa"),
    }


def test_ambiguous_lineages_protect_every_selection(tmp_path):
    site = Site.local(tmp_path)
    subjects = (
        automatic_subject(1),
        automatic_subject(2),
        automatic_boundary(3),
        automatic_boundary(4),
        scoped_points([("x", 5)], scope=None),
        scoped_points([("x", 6)], scope=None),
    )
    results = [run(subject, site) for subject in subjects]
    expected = frozenset(
        (result.report.outcomes[0].record, result.report.outcomes[0].try_number)
        for result in results
    )
    assert protected(site, 1) == expected
    assert "lineage" not in subjects[0].document["invocations"][0]
    assert revision_subject(1).document["invocations"][0]["lineage"] == [
        ["invocation", "revision_value.1"]
    ]


def test_a_shared_attempt_is_protected_if_any_lineage_keeps_it(tmp_path):
    site = Site.local(tmp_path)
    old = run(revision_subject(1), site)
    shared = run(automatic_subject(1), site)
    latest = run(revision_subject(2), site)

    assert shared["revision_value.1"].reused
    assert selected(old) == selected(shared)
    assert protected(site, 1) == {selected(old), selected(latest)}



def test_attempts_without_committed_selections_are_protected(tmp_path):
    site = Site.local(tmp_path)
    old = run(revision_subject(1), site)
    latest = run(revision_subject(2), site)
    direct_identity = attempt_identity(computation_digest="direct-exec").rendered
    direct = AttemptJournal(site.records_dir, direct_identity)
    old_record = AttemptJournal(site.records_dir, selected(old)[0])
    unselected = set()
    for journal in (direct, old_record):
        with journal.claim():
            number = journal.begin_try()
            journal.publish_terminal(try_number=number, outcome="failed", manifest={})
        unselected.add((journal.identity, number))

    before = {path: path.stat().st_mtime_ns for path in tmp_path.rglob("*")}
    projection = revision_projection(site.runs_dir, site.records_dir, site.work_dir, 1)
    assert projection.protected == {*unselected, selected(latest)}
    assert projection.covered == {selected(old), selected(latest)}
    assert before == {path: path.stat().st_mtime_ns for path in tmp_path.rglob("*")}


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        ("remove_header", "cannot read"),
        ("remove_selection", "missing or conflicting exact selection"),
        ("remove_outcome", "complete invocation accounting"),
        ("degrade", "degraded run history"),
    ],
)
def test_incomplete_or_degraded_coverage_refuses(tmp_path, damage, message):
    site = Site.local(tmp_path)
    result = run(revision_subject(1), site)
    directory = Path(result.history.location)
    if damage == "remove_header":
        (directory / "run.json").unlink()
    elif damage == "remove_selection":
        invocation = result.report.outcomes[0]
        link = directory / "selections" / slot(invocation.invocation_id) / "execution.json"
        execution = Path(json.loads(link.read_text())["location"])
        (execution / "workspace.json").unlink()
        (execution / "selection.json").unlink()
    elif damage == "remove_outcome":
        path = directory / "events.jsonl"
        events = [json.loads(row) for row in path.read_text().splitlines()]
        remaining = [row for row in events if row["event"] != "invocation_outcome"]
        path.write_text("".join(
            json.dumps({**row, "seq": seq}) + "\n" for seq, row in enumerate(remaining, 1)
        ))
    else:
        (directory / "persistence.json").write_text(json.dumps({
            "schema_version": 4, "status": "degraded", "errors": ["observations lost"]
        }))

    with pytest.raises(HistoryError, match=message):
        protected(site, 1)


def test_revision_coverage_requires_matching_exclusive_history_roots(tmp_path):
    site = Site.local(tmp_path / "store")
    original = run(revision_subject(1), site)

    with pytest.raises(HistoryError, match="complete run history"):
        protected_revisions(site.runs_dir, site.records_dir, tmp_path / "wrong-work", 1)
    other = Site(
        runs_dir=str(tmp_path / "other-runs"), records_dir=site.records_dir, work_dir=site.work_dir,
    )
    assert run(revision_subject(1), other)["revision_value.1"].reused

    with pytest.raises(HistoryError, match="complete run history"):
        protected(site, 1)
    assert read_accepted_runs(site.runs_dir) == ((1, original.run_id),)


def test_revision_coverage_refuses_a_recreated_attempt(tmp_path):
    site = Site.local(tmp_path)
    original = run(revision_subject(1), site)
    record, number = selected(original)
    journal = AttemptJournal(site.records_dir, record)
    started_at = journal.fold().try_at(number).started_at
    assert protected(site, 1) == {selected(original)}

    shutil.rmtree(site.work_dir)
    replacement = run(revision_subject(1), site)
    assert replacement.succeeded and not replacement["revision_value.1"].reused
    assert selected(replacement) == selected(original)
    assert journal.fold().try_at(number).started_at != started_at
    assert read_accepted_runs(site.runs_dir) == ((1, original.run_id), (2, replacement.run_id))
    with pytest.raises(HistoryError, match="selected try generation does not match"):
        protected(site, 1)


def test_coverage_supports_sites_using_implicit_workspace_root(tmp_path):
    site = Site(records_dir=str(tmp_path / "records"), runs_dir=str(tmp_path / "runs"))
    result = run(revision_subject(1), site)
    assert protected(site, 1) == {selected(result)}


def test_zero_protects_nothing_without_accessing_or_creating_history(tmp_path):
    records = tmp_path / "records"
    assert protected_revisions(None, records, None, 0) == frozenset()
    assert not list(tmp_path.iterdir())
    with pytest.raises(HistoryError, match="requires a runs_dir"):
        protected_revisions(None, records, None, 1)
    with pytest.raises(HistoryError, match="storage domain"):
        protected_revisions(tmp_path / "runs", records, None, 1)
    assert not list(tmp_path.iterdir())
