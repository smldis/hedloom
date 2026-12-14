import json
from pathlib import Path

import pytest

from hedloom import Reproducibility, Site, file, operation, run_study, study
from hedloom.history import HistoryError
from hedloom.revisions import revision_projection
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.reuse import scan_attempts
from hedloom_exec.watch import live_attempts


@operation(outputs={"events": file("events.jsonl")})
def _write_events(out):
    out.events.write_text('{"author": "study"}\n')


@study(name="tests.attempt-discovery")
def _subject():
    return {"events": _write_events.named("write")()}


@pytest.fixture
def shared_root(tmp_path):
    site = Site(work_dir=str(tmp_path / "work"), runs_dir=str(tmp_path / "runs"))
    result = run_study(
        _subject(), site=site, name="discovery", reproducibility=Reproducibility(enabled=False),
    )
    assert result.succeeded, result.summary()
    return site, result["write"].record, Path(result.value)


def test_scans_ignore_author_events_in_an_adjacent_workspace(shared_root):
    site, record, payload = shared_root
    root = Path(site.records_dir)
    assert payload.parent == root / f"{record}-0"
    assert payload.read_text() == '{"author": "study"}\n'
    assert (root / f"{record}.jsonl").is_file()
    (root / f"{record}.observations.jsonl").write_text('{"try": 0, "state": "DONE"}\n')

    low, high = "hedloom-" + "0" * 20, "hedloom-" + "f" * 20
    for identity in (high, low):
        journal = AttemptJournal(root, identity)
        with journal.claim():
            number = journal.begin_try()
            journal.append(
                "submit_intent",
                **{"try": number, "transport": "in-process", "substrate": "in-process"},
            )

    ordered = [low, record, high]
    assert [journal.identity for journal in AttemptJournal.discover(root)] == ordered
    assert [item.identity for item in scan_attempts(root)] == ordered
    assert [item.identity for item in live_attempts(root)] == [low, high]
    projection = revision_projection(site.runs_dir, root, site.work_dir, 1)
    assert projection.protected == {(identity, 0) for identity in ordered}
    assert projection.covered == {(record, 0)}


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        ("invalid-name", "invalid attempt record name"),
        ("legacy-directory", "legacy attempt record"),
        ("event-symlink", "invalid event log"),
        ("old-layout", "unsupported layout 5"),
        ("malformed-event", "malformed journal line"),
    ],
)
def test_revision_coverage_refuses_suspect_record_evidence(shared_root, damage, message):
    site, record, _payload = shared_root
    root = Path(site.records_dir)
    journal = AttemptJournal(root, record)
    if damage == "invalid-name":
        (root / "hedloom-not-a-record.jsonl").touch()
    elif damage == "legacy-directory":
        legacy = root / record
        legacy.mkdir()
        journal.log_path.rename(legacy / "events.jsonl")
    elif damage == "event-symlink":
        outside = journal.log_path.rename(root.parent / "outside-events")
        journal.log_path.symlink_to(outside)
    elif damage == "old-layout":
        header, *events = journal.log_path.read_text().splitlines()
        old_header = {**json.loads(header), "layout_version": 5}
        journal.log_path.write_text("\n".join([json.dumps(old_header), *events]) + "\n")
    else:
        with journal.log_path.open("a") as stream:
            stream.write("{broken\n")

    with pytest.raises(HistoryError, match=message):
        revision_projection(site.runs_dir, root, site.work_dir, 1)


def test_missing_records_root_remains_unverifiable_for_coverage(tmp_path):
    missing = tmp_path / "records"
    assert scan_attempts(missing) == live_attempts(missing) == ()
    with pytest.raises(FileNotFoundError):
        tuple(AttemptJournal.discover(missing))
    with pytest.raises(HistoryError, match="storage domain"):
        revision_projection(tmp_path / "runs", missing, None, 1)
