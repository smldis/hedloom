from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os

import pytest

from hedloom_exec.identity import attempt_identity, try_name
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.prune import (
    RetentionError, RetentionPolicy, RetentionRule, survey,
)
from workspace_evidence import mark_workspace, record_workspace


def _journal(tmp_path, label="point"):
    identity = attempt_identity(computation_digest=f"plan/{label}").rendered
    return AttemptJournal(tmp_path / "records", identity)


def _terminal(journal, outcome="failed", *, result=None):
    with journal.claim():
        number = journal.begin_try()
        if not any(event.event == "created" for event in journal.fold().events):
            journal.append(
                "created",
                **{"try": number, "operation": "work",
                   "input_digest": "digest"},
            )
        path = journal.root.parent / "work" / try_name(journal.identity, number)
        record_workspace(journal, number, path)
        journal.publish_terminal(
            try_number=number, outcome=outcome, manifest=result or {},
        )
    return number


def _workspace(tmp_path, journal, number, content=b"payload"):
    path = tmp_path / "work" / try_name(journal.identity, number)
    path.mkdir(parents=True)
    mark_workspace(path)
    (path / "result.bin").write_bytes(content)
    return path


def _policy(*rules, floor="0s"):
    return RetentionPolicy(tuple(rules), floor=floor)


def _failed(**changes):
    values = dict(name="failures", outcome=("failed",))
    values.update(changes)
    return RetentionRule(**values)


def test_a_survey_removes_nothing(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    workspace = _workspace(tmp_path, journal, number)
    found = survey(journal.root, _policy(_failed()),
                   work_dir=tmp_path / "work")
    assert len(found.candidates) == 1
    assert (workspace / "result.bin").read_bytes() == b"payload"
    assert not any(event.event == "workspace_removed" for event in journal.events())


def test_survey_reuses_folded_terminal_manifests(tmp_path, monkeypatch):
    journal = _journal(tmp_path)
    for _ in range(3):
        number = _terminal(journal)
        _workspace(tmp_path, journal, number)

    folds = []
    fold = AttemptJournal.fold

    def counted_fold(journal):
        folds.append(journal.identity)
        return fold(journal)

    monkeypatch.setattr(AttemptJournal, "fold", counted_fold)
    found = survey(journal.root, _policy(_failed()), work_dir=tmp_path / "work")
    assert [candidate.try_number for candidate in found.candidates] == [0, 1, 2]
    assert folds == [journal.identity]


def test_a_survey_creates_no_directory_it_inspects(tmp_path):
    root = tmp_path / "absent-records"
    work = tmp_path / "absent-work"
    assert survey(root, _policy(_failed()), work_dir=work).candidates == ()
    assert not root.exists()
    assert not work.exists()


def test_a_survey_reports_the_bytes_it_would_free(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    _workspace(tmp_path, journal, number, b"12345")
    found = survey(journal.root, _policy(_failed()),
                   work_dir=tmp_path / "work")
    assert found.freed_bytes == 5
    assert found.as_data()["freed_bytes"] == 5


def test_conditions_within_a_rule_are_anded(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    _workspace(tmp_path, journal, number, b"123")
    rule = _failed(older_than="0s", larger_than="4B")
    found = survey(journal.root, _policy(rule),
                   work_dir=tmp_path / "work")
    assert found.candidates == ()
    assert found.skipped[0].reason == "no-rule"


def test_rules_are_ored_with_each_other(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    _workspace(tmp_path, journal, number, b"123")
    too_large = _failed(name="large", larger_than="4B")
    old = _failed(name="old", older_than="0s")
    found = survey(journal.root, _policy(too_large, old),
                   work_dir=tmp_path / "work")
    assert found.candidates[0].rule == "old"


def test_the_floor_overrides_every_rule(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    _workspace(tmp_path, journal, number)
    found = survey(journal.root, _policy(_failed(), floor="1w"),
                   work_dir=tmp_path / "work")
    assert found.skipped[0].reason == "floor"


def test_unreconciled_is_never_selected(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal, "unreconciled")
    _workspace(tmp_path, journal, number)
    rule = RetentionRule("old", older_than="0s")
    found = survey(journal.root, _policy(rule),
                   work_dir=tmp_path / "work")
    assert found.skipped[0].reason == "unreconciled"


def test_a_rule_that_would_select_unreconciled_is_refused():
    with pytest.raises(RetentionError, match="never selectable"):
        RetentionRule("wrong", outcome=("unreconciled",))


def test_a_rule_with_no_condition_is_refused():
    with pytest.raises(RetentionError, match="no selection condition"):
        RetentionRule("everything")


def test_an_unknown_policy_key_is_refused():
    with pytest.raises(RetentionError, match="unknown key"):
        RetentionPolicy.from_toml({"rule": [], "mystery": True})


def test_a_malformed_duration_is_refused_not_coerced():
    with pytest.raises(RetentionError, match="malformed duration"):
        RetentionRule("bad", older_than="two weeks")


def test_a_single_outcome_string_is_refused_rather_than_split_into_letters():
    with pytest.raises(RetentionError, match="not the single string 'failed'"):
        RetentionRule("careless", outcome="failed")


def test_an_outcome_that_is_not_a_sequence_is_refused():
    with pytest.raises(RetentionError, match="sequence of outcome names"):
        RetentionRule("careless", outcome=7)


def test_default_policy_has_no_try_order_protection(tmp_path):
    journal = _journal(tmp_path)
    first = _terminal(journal)
    second = _terminal(journal)
    _workspace(tmp_path, journal, first)
    _workspace(tmp_path, journal, second)
    found = survey(journal.root, _policy(_failed()), work_dir=tmp_path / "work")
    assert [item.try_number for item in found.candidates] == [first, second]


@pytest.mark.parametrize("value", [-1, True, 1.5, "1"])
def test_keep_latest_must_be_a_non_negative_integer(value):
    with pytest.raises(RetentionError, match="non-negative integer"):
        RetentionPolicy((_failed(),), keep_latest=value)


def test_keep_latest_belongs_to_the_policy():
    rule = {"name": "failed", "outcome": ["failed"]}
    assert RetentionPolicy.from_toml({"rule": [rule]}).keep_latest == 0
    assert RetentionPolicy.from_toml({"keep_latest": 2, "rule": [rule]}).keep_latest == 2
    with pytest.raises(RetentionError, match="move per-rule keep_latest"):
        RetentionPolicy.from_toml({"rule": [{**rule, "keep_latest": 1}]})


def test_positive_preview_requires_exact_generation_coverage(tmp_path):
    journal = _journal(tmp_path)
    older, latest = _terminal(journal), _terminal(journal)
    for number in (older, latest):
        _workspace(tmp_path, journal, number)
    policy = RetentionPolicy((_failed(),), floor="0s", keep_latest=1)
    work = tmp_path / "work"
    with pytest.raises(RetentionError, match="verified run-history coverage"):
        survey(journal.root, policy, work_dir=work)
    coverage = frozenset(
        (journal.identity, item.number, item.started_at) for item in journal.fold().tries
    )
    protected = frozenset({(journal.identity, latest)})
    preview = survey(
        journal.root, policy, work_dir=work,
        protected_revisions=protected, revision_coverage=coverage,
    )
    assert [item.try_number for item in preview.candidates] == [older]
    assert [(item.try_number, item.reason) for item in preview.skipped] == [(latest, "revision")]

    stale = survey(
        journal.root, policy, work_dir=work, protected_revisions=protected,
        revision_coverage=frozenset({(journal.identity, older, "other-generation")}),
    )
    assert not stale.candidates
    assert stale.skipped[0].reason == "unverified-attempt"


def test_workspace_ownership_does_not_transfer_to_another_work_root(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    foreign_root = tmp_path / "foreign"
    workspace = foreign_root / try_name(journal.identity, number)
    workspace.mkdir(parents=True)
    mark_workspace(workspace)
    (workspace / "foreign").write_text("leave intact")

    preview = survey(journal.root, _policy(_failed()), work_dir=foreign_root)

    assert not preview.candidates
    assert preview.skipped[0].reason == "workspace-mismatch"
    assert preview.apply().removed == ()
    assert (workspace / "foreign").read_text() == "leave intact"


def test_keep_logs_spares_stdout_and_stderr(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    workspace = _workspace(tmp_path, journal, number, b"123")
    (workspace / "stdout.log").write_bytes(b"stdout")
    (workspace / "stderr.log").write_bytes(b"stderr")
    found = survey(journal.root, _policy(_failed(keep_logs=True)),
                   work_dir=tmp_path / "work")
    assert found.freed_bytes == 3


def test_a_matching_reusable_result_reports_recomputation(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal, "succeeded")
    _workspace(tmp_path, journal, number)
    rule = RetentionRule("success", outcome=("succeeded",))
    found = survey(journal.root, _policy(rule),
                   work_dir=tmp_path / "work")
    assert found.candidates[0].would_recompute


def test_excluded_selection_is_retained_until_a_later_survey(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal, "succeeded")
    workspace = _workspace(tmp_path, journal, number)
    policy = _policy(RetentionRule("success", outcome=("succeeded",)))
    found = survey(
        journal.root, policy, work_dir=tmp_path / "work",
        exclude=frozenset({(journal.identity, number)}),
    )
    assert not found.candidates and found.skipped[0].reason == "current-run"
    assert found.apply().removed == () and workspace.exists()


def test_another_active_try_keeps_the_record_workspace(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal, "succeeded")
    workspace = _workspace(tmp_path, journal, number)
    with journal.claim():
        journal.begin_try()
    policy = _policy(RetentionRule("success", outcome=("succeeded",)))

    found = survey(journal.root, policy, work_dir=tmp_path / "work")

    assert not found.candidates and found.skipped[0].reason == "active-attempt"
    assert workspace.exists()


@pytest.mark.parametrize("location", ["workspace", "nested", "outside"])
def test_only_borrowed_paths_in_the_candidate_workspace_prevent_removal(tmp_path, location):
    journal = _journal(tmp_path)
    workspace = tmp_path / "work" / try_name(journal.identity, 0)
    outside = tmp_path / "external"
    outside.write_text("borrowed")
    address = {"workspace": workspace, "nested": workspace / "borrowed", "outside": outside}[location]
    manifest = {"artifacts": [{"kind": "file", "address": str(address), "ownership": "borrowed"}]}
    number = _terminal(journal, "succeeded", result=manifest)
    _workspace(tmp_path, journal, number)
    if location == "nested":
        address.write_text("borrowed")
    (workspace / "link-to-external").symlink_to(outside)
    policy = _policy(RetentionRule("success", outcome=("succeeded",), keep_logs=False))

    found = survey(journal.root, policy, work_dir=tmp_path / "work")

    if location == "outside":
        assert found.apply().removed
        assert not workspace.exists()
        assert outside.read_text() == "borrowed"
    else:
        assert not found.candidates and found.skipped[0].reason == "borrowed"
        assert address.exists()


def test_a_non_terminal_try_is_never_a_candidate(tmp_path):
    journal = _journal(tmp_path)
    with journal.claim():
        number = journal.begin_try()
    found = survey(journal.root, _policy(_failed()),
                   work_dir=tmp_path / "work")
    assert found.skipped[0].reason == "non-terminal"
    assert found.skipped[0].try_number == number


def test_a_workspace_outside_the_roots_is_refused(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    work = tmp_path / "work"
    work.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    os.symlink(outside, work / try_name(journal.identity, number))
    found = survey(journal.root, _policy(_failed()), work_dir=work)
    assert found.skipped[0].reason == "outside-roots"


def test_the_survey_explains_every_skip_with_a_reason(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    _workspace(tmp_path, journal, number)
    found = survey(journal.root, _policy(_failed(), floor="1w"),
                   work_dir=tmp_path / "work")
    assert all(item.reason for item in found.skipped)
    assert "skipped" in found.summary()


def test_larger_than_measures_the_workspace_not_the_record(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    _workspace(tmp_path, journal, number, b"12345")
    assert journal.log_path.stat().st_size >= 100
    found = survey(
        journal.root,
        _policy(_failed(larger_than="6B")), work_dir=tmp_path / "work",
    )
    assert found.candidates == ()


def test_larger_than_walks_directory_outputs(tmp_path):
    journal = _journal(tmp_path)
    result = {"artifacts": [{"name": "tree", "kind": "directory",
                              "address": "ignored", "size": 0}]}
    number = _terminal(journal, result=result)
    workspace = _workspace(tmp_path, journal, number, b"")
    tree = workspace / "tree"
    tree.mkdir()
    (tree / "nested.bin").write_bytes(b"12345")
    found = survey(
        journal.root,
        _policy(_failed(larger_than="5B")), work_dir=tmp_path / "work",
    )
    assert found.candidates[0].bytes == 5


def test_larger_than_refuses_an_artifact_whose_kind_is_unknown(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal, result={"artifacts": [{"kind": "mystery"}]})
    _workspace(tmp_path, journal, number)
    with pytest.raises(RetentionError, match="cannot determine"):
        survey(journal.root, _policy(_failed(larger_than="1B")),
               work_dir=tmp_path / "work")


def test_older_than_measures_publication_not_file_mtime(tmp_path):
    journal = _journal(tmp_path)
    number = _terminal(journal)
    workspace = _workspace(tmp_path, journal, number)
    old = (datetime.now(timezone.utc) - timedelta(days=30)).timestamp()
    os.utime(workspace / "result.bin", (old, old))
    found = survey(
        journal.root,
        _policy(_failed(older_than="7d")), work_dir=tmp_path / "work",
    )
    assert found.candidates == ()


def test_a_survey_of_an_empty_root_is_not_an_error(tmp_path):
    found = survey(tmp_path / "empty", _policy(_failed()),
                   work_dir=tmp_path / "work")
    assert found.candidates == ()
    assert found.skipped == ()
