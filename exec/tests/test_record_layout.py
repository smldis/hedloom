from hedloom_exec.identity import attempt_identity
from hedloom_exec.journal import AttemptJournal, JournalError, LAYOUT_VERSION
from hedloom_exec.pins import pin as make_pin, verify
from hedloom_exec.reuse import scan_attempts
from hedloom_exec.watch import ObservationLog

import pytest


def test_a_pin_records_the_layout_it_was_made_under(tmp_path):
    identity = attempt_identity(computation_digest="plan/point").rendered
    journal = AttemptJournal(tmp_path / "records", identity)
    with journal.claim():
        number = journal.begin_try()
        journal.publish_terminal(try_number=number, outcome="failed", manifest={})
    workspace = tmp_path / "work" / f"{identity}-{number}"
    workspace.mkdir(parents=True)
    made = make_pin(journal, try_number=number, work_dir=tmp_path / "work",
                    reason="keep", freeze=False)
    assert made.layout == LAYOUT_VERSION


def test_verify_reports_layout_changed_rather_than_drift(tmp_path):
    identity = attempt_identity(computation_digest="plan/point").rendered
    journal = AttemptJournal(tmp_path / "records", identity)
    with journal.claim():
        number = journal.begin_try()
        journal.publish_terminal(try_number=number, outcome="failed", manifest={})
    workspace = tmp_path / "work" / f"{identity}-{number}"
    workspace.mkdir(parents=True)
    made = make_pin(journal, try_number=number, work_dir=tmp_path / "work",
                    reason="keep", freeze=False)
    (workspace / "drift").write_text("changed")
    checked = verify(made, layout=LAYOUT_VERSION + 1)
    assert checked.outcome == "layout-changed"
    assert checked.drifted == ()


def test_discovery_refuses_a_legacy_record(tmp_path):
    legacy = tmp_path / ("hedloom-" + "0" * 20)
    legacy.mkdir()
    (legacy / "events.jsonl").write_text("")
    with pytest.raises(JournalError, match="legacy attempt record"):
        tuple(AttemptJournal.discover(tmp_path))


def test_flat_discovery_ignores_observations_and_workspace_files(tmp_path):
    identity = attempt_identity(computation_digest="record-layout").rendered
    journal = AttemptJournal(tmp_path, identity)
    with journal.claim():
        journal.begin_try()
    workspace = tmp_path / f"{identity}-0"
    workspace.mkdir()
    (workspace / "events.jsonl").write_text("authored output\n")
    (tmp_path / "unrelated.jsonl").write_text("unrelated\n")
    observer = ObservationLog(tmp_path, identity)
    observer.record(0, "running")

    assert [found.log_path for found in AttemptJournal.discover(tmp_path)] == [journal.log_path]
    assert [found.log_path for found in scan_attempts(tmp_path)] == [journal.log_path]
    assert observer.path == tmp_path / f"{identity}.observations.jsonl"


@pytest.mark.parametrize("kind", ["bad-name", "directory", "symlink"])
def test_discovery_refuses_suspect_flat_journal_paths(tmp_path, kind):
    identity = attempt_identity(computation_digest="invalid-record").rendered
    reserved = tmp_path / f"{identity}.jsonl"
    if kind == "bad-name":
        (tmp_path / "hedloom-invalid.jsonl").touch()
    elif kind == "directory":
        reserved.mkdir()
    else:
        reserved.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(JournalError, match="invalid attempt record name|invalid event log"):
        tuple(AttemptJournal.discover(tmp_path))


@pytest.mark.parametrize("identity", ["../outside", "/absolute", "nested/name", "nested\\name", "safe.observations"])
def test_direct_attempt_and_observer_paths_reject_unsafe_names(tmp_path, identity):
    for reader in (AttemptJournal, ObservationLog):
        with pytest.raises(JournalError, match="invalid attempt record basename"):
            reader(tmp_path / "records", identity)
    assert list(tmp_path.iterdir()) == []


def test_observation_writer_cannot_follow_a_symlink(tmp_path):
    observation = ObservationLog(tmp_path / "records", "safe-direct")
    observation.path.parent.mkdir()
    outside = tmp_path / "outside"
    outside.write_bytes(b"keep")
    observation.path.symlink_to(outside)

    with pytest.raises(OSError):
        observation.record(0, "running")

    assert outside.read_bytes() == b"keep"
