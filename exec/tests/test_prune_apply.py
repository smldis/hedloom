from __future__ import annotations

from pathlib import Path

import pytest

from hedloom_exec.attempt import AttemptError, accept_for_reuse
from hedloom_exec.durability import Durability, execute
from hedloom_exec.identity import attempt_identity, try_name
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.pins import PinError, pin
from hedloom_exec.prune import RetentionError, RetentionPolicy, RetentionRule, acquire_consumer, survey
from hedloom_exec.transport import InProcessTransport, Observation
from workspace_evidence import mark_workspace, record_workspace


def _record(tmp_path, label="point", *, content=b"payload", outcome="failed", same_root=False):
    identity = attempt_identity(computation_digest=f"plan/{label}").rendered
    journal = AttemptJournal(tmp_path / "records", identity)
    with journal.claim():
        number = journal.begin_try()
        journal.append(
            "created",
            **{"try": number, "operation": "work", "input_digest": label},
        )
        work_root = journal.root if same_root else tmp_path / "work"
        workspace = work_root / try_name(identity, number)
        record_workspace(journal, number, workspace)
        journal.publish_terminal(try_number=number, outcome=outcome, manifest={})
    workspace.mkdir(parents=True)
    mark_workspace(workspace)
    (workspace / "result.bin").write_bytes(content)
    return journal, number, workspace


def _policy(*, keep_logs=False, keep_latest=0):
    return RetentionPolicy((RetentionRule(
        "spent", outcome=("failed",), keep_logs=keep_logs,
    ),), floor="0s", keep_latest=keep_latest)


def _survey(tmp_path, policy=None):
    return survey(tmp_path / "records", policy or _policy(),
                  work_dir=tmp_path / "work")


def test_apply_removes_exactly_what_the_survey_named(tmp_path):
    _journal, _number, workspace = _record(tmp_path)
    untouched = tmp_path / "work" / "ordinary-directory"
    untouched.mkdir()
    report = _survey(tmp_path).apply()
    assert [item.workspace for item in report.removed] == [workspace]
    assert not workspace.exists()
    assert untouched.exists()


def test_apply_records_workspace_removed_in_the_record(tmp_path):
    journal, number, _workspace = _record(tmp_path)
    _survey(tmp_path).apply(actor="operator")
    event = next(item for item in journal.events() if item.event == "workspace_removed")
    assert event.data["try"] == number
    assert event.data["actor"] == "operator"
    assert event.data["rule"] == "spent"


def test_apply_leaves_the_record_journal_intact(tmp_path):
    journal, _number, _workspace = _record(tmp_path)
    _survey(tmp_path).apply()
    assert journal.log_path.is_file()


def test_pruning_in_the_records_root_keeps_the_sibling_journal(tmp_path):
    journal, number, workspace = _record(tmp_path, same_root=True)
    before = journal.log_path.read_bytes()
    other = AttemptJournal(journal.root, attempt_identity(computation_digest="other").rendered)
    with other.claim():
        other.begin_try()
    other_before = other.log_path.read_bytes()

    survey(journal.root, _policy()).apply()

    assert not workspace.exists()
    assert journal.log_path.read_bytes().startswith(before)
    assert journal.read_manifest(number)["outcome"] == "failed"
    assert other.log_path.read_bytes() == other_before


def test_apply_rechecks_preconditions_under_the_claim(tmp_path):
    """A protection acquired after the survey still stops the removal."""

    from hedloom_exec.pins import pin

    journal, number, workspace = _record(tmp_path)
    proposal = _survey(tmp_path)
    pin(journal, try_number=number, work_dir=tmp_path / "work",
        reason="wanted after all", actor="tester", freeze=False)
    report = proposal.apply()
    assert report.removed == ()
    assert report.skipped[0].try_number == number
    assert report.skipped[0].reason == "pinned"
    assert workspace.exists()


def test_apply_skips_a_contended_record_rather_than_waiting(tmp_path):
    journal, _number, workspace = _record(tmp_path)
    proposal = _survey(tmp_path)
    with journal.claim():
        report = proposal.apply()
    assert report.skipped[0].reason == "contended"
    assert workspace.exists()


def test_the_removal_event_is_written_before_the_bytes_go(tmp_path, monkeypatch):
    journal, _number, workspace = _record(tmp_path)
    import hedloom_exec.prune as prune_module

    original = prune_module._remove_workspace

    def observed(path, *, keep_logs, owner_marker):
        assert path == workspace
        assert journal.fold().current.workspace_removal_pending is not None
        assert not journal.fold().current.workspace_removed
        return original(path, keep_logs=keep_logs, owner_marker=owner_marker)

    monkeypatch.setattr(prune_module, "_remove_workspace", observed)
    _survey(tmp_path).apply()


def test_a_crash_after_the_event_and_before_the_unlink_self_heals(
    tmp_path, monkeypatch
):
    journal, _number, workspace = _record(tmp_path)
    proposal = _survey(tmp_path)
    import hedloom_exec.prune as prune_module

    original = prune_module._remove_workspace

    def crash(_path, *, keep_logs, owner_marker):
        raise RuntimeError("injected crash")

    monkeypatch.setattr(prune_module, "_remove_workspace", crash)
    with pytest.raises(RuntimeError, match="injected"):
        proposal.apply()
    assert workspace.exists()
    assert journal.fold().current.workspace_removal_pending is not None
    assert not journal.fold().current.workspace_removed
    monkeypatch.setattr(prune_module, "_remove_workspace", original)
    proposal.apply()
    assert not workspace.exists()
    assert len([e for e in journal.events() if e.event == "workspace_removed"]) == 1


def test_apply_stops_at_the_byte_limit(tmp_path):
    _record(tmp_path, "one", content=b"123")
    _record(tmp_path, "two", content=b"456")
    report = _survey(tmp_path).apply(limit_bytes=3)
    assert len(report.removed) == 1
    assert report.freed_bytes == 3
    assert report.stopped_at_limit


def test_pruning_a_try_does_not_change_the_next_try_number(tmp_path):
    journal, number, _workspace = _record(tmp_path)
    _survey(tmp_path).apply()
    with journal.claim():
        next_number = journal.begin_try()
    assert next_number == number + 1


def test_pruning_a_try_does_not_change_what_reuse_returns(tmp_path):
    journal, _first, old_workspace = _record(tmp_path)
    with journal.claim():
        second = journal.begin_try()
        journal.publish_terminal(try_number=second, outcome="succeeded", manifest={})
    current_workspace = tmp_path / "work" / try_name(journal.identity, second)
    current_workspace.mkdir()
    (current_workspace / "result.bin").write_bytes(b"current")
    _survey(tmp_path).apply()
    assert not old_workspace.exists()
    assert journal.read_manifest()["try"] == second
    assert current_workspace.exists()


def test_keep_logs_preserves_diagnostics_while_removing_payload(tmp_path):
    journal, _number, workspace = _record(tmp_path)
    (workspace / "stdout.log").write_text("out")
    (workspace / "stderr.log").write_text("err")
    proposal = _survey(tmp_path, _policy(keep_logs=True))
    report = proposal.apply()
    assert report.freed_bytes == len(b"payload")
    assert {item.name for item in workspace.iterdir() if not item.name.startswith(".")} == {
        "stderr.log", "stdout.log",
    }
    assert len(list(workspace.glob(".hedloom-workspace-*"))) == 1
    assert proposal.apply().removed == ()
    assert _survey(tmp_path, _policy(keep_logs=True)).candidates == ()
    assert len([event for event in journal.events() if event.event == "workspace_removed"]) == 1


def test_a_run_after_pruning_behaves_as_if_nothing_was_pruned(tmp_path):
    class FailedWork:
        name = "failed-work"
        discovery_is_authoritative = True

        def __init__(self):
            self.results = {}

        def submit(self, name, bundle):
            workdir = bundle["workdir"]
            from pathlib import Path

            Path(workdir, "evidence").write_text(name)
            self.results[name] = Observation("failed", {"expected": True})
            return {"identity": name, "workdir": workdir}

        def discover(self, name):
            return self.results.get(name)

        def poll(self, handle):
            return self.results[handle["identity"]]

        def cancel(self, handle):
            return None

    transport = FailedWork()
    options = {
        "durability": Durability.RECORDED,
        "records_dir": str(tmp_path / "records"),
        "work_dir": str(tmp_path / "work"),


    }
    first = execute(transport, {"operation": "work"}, **options)
    survey(tmp_path / "records", _policy(), work_dir=tmp_path / "work").apply()
    second = execute(transport, {"operation": "work"}, **options)
    assert first.outcome == second.outcome == "failed"
    assert [item.number for item in second.journal.fold().tries] == [0, 1]
    assert (tmp_path / "work" / try_name(second.journal.identity, 1)).is_dir()


def test_apply_only_folds_the_claimed_computation(tmp_path, monkeypatch):
    for label in ("first", "second", "third"):
        _record(tmp_path, label)
    proposal = _survey(tmp_path)
    assert len(proposal.candidates) == 3
    folded = []
    original = AttemptJournal.fold

    def track_fold(journal):
        folded.append(journal.identity)
        return original(journal)

    monkeypatch.setattr(AttemptJournal, "fold", track_fold)
    report = proposal.apply(limit_bytes=1)

    assert len(report.removed) == 1
    assert folded == [proposal.candidates[0].identity]


def test_positive_policy_applies_only_covered_attempts(tmp_path):
    failed, first, failed_workspace = _record(tmp_path, "failed")
    cancelled, second, cancelled_workspace = _record(tmp_path, "cancelled", outcome="cancelled")
    _, _, unknown_workspace = _record(tmp_path, "unknown")
    succeeded, third, succeeded_workspace = _record(tmp_path, "success", outcome="succeeded")
    with succeeded.claim():
        succeeded.withdraw_reuse(third)
    policy = RetentionPolicy(
        (RetentionRule("spent", outcome=("failed", "cancelled", "succeeded"), keep_logs=False),),
        floor="0s", keep_latest=1,
    )
    coverage = frozenset(
        (journal.identity, number, journal.fold().try_at(number).started_at)
        for journal, number in ((failed, first), (cancelled, second), (succeeded, third))
    )
    proposal = survey(
        failed.root, policy, work_dir=tmp_path / "work",
        protected_revisions=frozenset(), revision_coverage=coverage,
    )
    with pytest.raises(RetentionError, match="offline maintenance gate"):
        proposal.apply()
    report = proposal._apply_under_gate()
    assert {item.workspace for item in report.removed} == {
        failed_workspace, cancelled_workspace, succeeded_workspace,
    }
    assert unknown_workspace.exists()
    assert {item.reason for item in proposal.skipped} == {"unverified-attempt"}


def test_replacing_the_workspace_after_survey_refuses_removal(tmp_path):
    journal, _, workspace = _record(tmp_path)
    proposal = _survey(tmp_path)
    original = workspace.rename(tmp_path / "original")
    workspace.mkdir()
    (workspace / "foreign").write_text("leave intact")

    report = proposal.apply()

    assert not report.removed
    assert report.skipped[0].reason == "workspace-mismatch"
    assert (workspace / "foreign").read_text() == "leave intact"
    assert (original / "result.bin").exists()
    assert all(event.event != "workspace_removed" for event in journal.events())


def test_swapping_to_a_symlink_after_removal_intent_cannot_remove_foreign_payload(tmp_path, monkeypatch):
    _, _, workspace = _record(tmp_path)
    proposal = _survey(tmp_path, _policy(keep_logs=True))
    foreign = tmp_path / "foreign"
    foreign.mkdir()
    mark_workspace(foreign)
    (foreign / "payload").write_text("leave intact")
    original = tmp_path / "original"
    append = AttemptJournal.append

    def replace_workspace_after_intent(journal, event, **data):
        committed = append(journal, event, **data)
        if event == "workspace_removal_pending":
            workspace.rename(original)
            workspace.symlink_to(foreign, target_is_directory=True)
        return committed

    monkeypatch.setattr(AttemptJournal, "append", replace_workspace_after_intent)
    report = proposal.apply()

    assert not report.removed
    assert report.skipped[0].reason == "workspace-mismatch"
    assert (foreign / "payload").read_text() == "leave intact"
    assert (original / "result.bin").exists()


def test_zero_policy_refuses_a_recreated_attempt_generation(tmp_path):
    journal, number, workspace = _record(tmp_path)
    proposal = _survey(tmp_path)
    original = workspace.rename(tmp_path / "original")
    journal.log_path.unlink()
    fresh, same_number, replacement = _record(tmp_path)
    assert fresh.identity == journal.identity and same_number == number
    assert proposal.candidates[0].started_at != fresh.fold().current.started_at

    report = proposal.apply()

    assert not report.removed
    assert report.skipped[0].reason == "changed-evidence"
    assert (original / "result.bin").exists()
    assert (replacement / "result.bin").exists()


def test_recheck_refuses_to_change_the_rule_selected_by_the_survey(tmp_path):
    _, _, workspace = _record(tmp_path)
    (workspace / "stderr.log").write_text("preserve diagnostics")
    policy = RetentionPolicy((
        RetentionRule("keep-logs", outcome=("failed",), larger_than="7B", keep_logs=True),
        RetentionRule("remove-all", outcome=("failed",), keep_logs=False),
    ), floor="0s")
    proposal = _survey(tmp_path, policy)
    assert proposal.candidates[0].rule == "keep-logs"
    (workspace / "result.bin").write_bytes(b"x")

    report = proposal.apply()

    assert not report.removed
    assert report.skipped[0].reason == "changed-evidence"
    assert (workspace / "stderr.log").read_text() == "preserve diagnostics"


@pytest.mark.parametrize("root_name", ["records", "work"])
def test_apply_respects_consumers_of_both_roots(tmp_path, root_name):
    journal, _, workspace = _record(tmp_path)
    proposal = _survey(tmp_path)
    with acquire_consumer(tmp_path / root_name), acquire_consumer(tmp_path / root_name):
        with pytest.raises(RetentionError, match="work root is busy"):
            proposal.apply()
        assert journal.fold().current.workspace_removal_pending is None
        assert workspace.is_dir()

    assert proposal.apply().removed
    assert all((tmp_path / root / ".run-history" / "consumers.lock").is_file()
               for root in ("records", "work"))


def test_empty_apply_creates_no_roots(tmp_path):
    proposal = _survey(tmp_path)
    assert proposal.apply().removed == ()
    assert list(tmp_path.iterdir()) == []


def test_consumer_guard_rejects_a_symlink(tmp_path):
    directory = tmp_path / ".run-history"
    directory.mkdir()
    external = tmp_path / "external"
    external.write_bytes(b"keep")
    (directory / "consumers.lock").symlink_to(external)
    with pytest.raises(OSError):
        acquire_consumer(tmp_path)
    assert external.read_bytes() == b"keep"


def test_success_eviction_withdraws_reuse_and_next_run_recomputes(tmp_path):
    runs = []

    class Writer(InProcessTransport):
        def submit(self, identity, bundle):
            runs.append(identity)
            (Path(bundle["workdir"]) / "output").write_text(str(len(runs)))
            return super().submit(identity, bundle)

    transport = Writer({"work": lambda: None})
    bundle = {"operation": "work", "outputs": {"out": {"path": "output"}}}
    options = {
        "durability": Durability.RECORDED,
        "records_dir": str(tmp_path / "records"), "work_dir": str(tmp_path / "work"),
    }
    first = execute(transport, bundle, **options)
    historical = first.journal.read_manifest(0)
    policy = RetentionPolicy((RetentionRule("spent", outcome=("succeeded",)),), floor="0s")
    proposal = _survey(tmp_path, policy)
    assert proposal.candidates[0].would_recompute
    assert proposal.as_data()["candidates"][0]["would_recompute"]

    assert proposal.apply().removed
    assert first.journal.read_manifest() is None
    assert first.journal.read_manifest(0) == historical
    assert not Path(first.address("out")).exists()
    later = execute(transport, bundle, **options)
    assert later.try_number == 1 and later.disposition == "claimed"
    assert Path(later.address("out")).read_text() == "2"


def test_pending_removal_refuses_pin_and_accept_then_finalizes_absence(tmp_path, monkeypatch):
    journal, number, workspace = _record(tmp_path, outcome="succeeded")
    policy = RetentionPolicy(
        (RetentionRule("spent", outcome=("succeeded",), keep_logs=False),), floor="0s",
    )
    old = _survey(tmp_path, policy)
    append = AttemptJournal.append

    def stop_before_completion(journal, event, **data):
        if event == "workspace_removed":
            raise OSError("injected commit failure")
        return append(journal, event, **data)

    with monkeypatch.context() as patch:
        patch.setattr(AttemptJournal, "append", stop_before_completion)
        with pytest.raises(OSError, match="injected commit failure"):
            old.apply()

    assert not workspace.exists()
    assert journal.read_manifest() is None
    assert not journal.fold().current.workspace_removed
    with pytest.raises(AttemptError, match="recorded workspace removal"):
        accept_for_reuse(journal, reason="review")
    with pytest.raises(PinError, match="recorded workspace removal"):
        pin(journal, try_number=number, work_dir=tmp_path / "work",
            reason="review", freeze=False)
    assert not _survey(tmp_path).candidates
    resumed = _survey(tmp_path, policy).apply()
    assert len(resumed.removed) == 1 and resumed.freed_bytes == 0
    assert journal.fold().current.workspace_removed
    assert journal.fold().current.workspace_removal_pending is None


def test_partial_removal_keeps_marker_and_rechecks_original_bytes(tmp_path, monkeypatch):
    journal, _, workspace = _record(tmp_path, content=b"")
    payload = workspace / "payload"
    payload.mkdir()
    (payload / "nested").write_bytes(b"12345")
    policy = RetentionPolicy(
        (RetentionRule("spent", outcome=("failed",), larger_than="5B", keep_logs=False),),
        floor="0s",
    )
    import hedloom_exec.prune as prune_module

    def fail(descriptor, _name):
        assert descriptor >= 0
        (payload / "nested").unlink()
        raise OSError("injected partial deletion")

    with monkeypatch.context() as patch:
        patch.setattr(prune_module, "_remove_tree_at", fail)
        with pytest.raises(OSError, match="injected partial"):
            _survey(tmp_path, policy).apply()

    assert len(list(workspace.glob(".hedloom-workspace-*"))) == 1
    assert journal.fold().current.workspace_removal_pending is not None
    assert _survey(tmp_path, policy).apply().removed
    assert not workspace.exists()
