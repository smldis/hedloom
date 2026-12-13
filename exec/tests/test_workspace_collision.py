from pathlib import Path

import pytest

from hedloom_exec.attempt import ReconciliationError
from hedloom_exec.durability import Durability, execute
from hedloom_exec.identity import attempt_identity, try_name
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.reuse import input_digest
from hedloom_exec.transport import InProcessTransport, SubmissionRefused


BUNDLE = {"operation": "write", "outputs": {"payload": {"path": "payload.txt"}}}
RECORD = attempt_identity(computation_digest=input_digest(BUNDLE)).rendered


class Writer(InProcessTransport):
    def __init__(self, text):
        super().__init__({"write": lambda: None})
        self.text = text
        self.submissions = []

    def submit(self, identity, bundle):
        self.submissions.append(identity)
        (Path(bundle["workdir"]) / "payload.txt").write_text(self.text)
        return super().submit(identity, bundle)


def _run(transport, records, work):
    return execute(
        transport, BUNDLE, durability=Durability.RECORDED,
        records_dir=str(records), work_dir=str(work),
    )


def _assert_unsubmitted(records, selection):
    assert selection.record == RECORD
    assert selection.try_number == 0
    assert not selection.workspace_known
    journal = AttemptJournal(records, RECORD)
    assert journal.fold().phase == "unsubmitted"
    assert journal.read_manifest(0) is None
    assert "submit_intent" not in {event.event for event in journal.events()}


def test_separate_record_roots_cannot_share_a_try_workspace(tmp_path):
    work = tmp_path / "work"
    first_records = tmp_path / "first-records"
    other_records = tmp_path / "other-records"
    first = _run(Writer("first"), first_records, work)
    path = Path(first.address("payload"))
    manifest = first.journal.manifest_path(0).read_bytes()
    second = Writer("second")

    with pytest.raises(ReconciliationError, match="already exists.*separate work_dir") as error:
        _run(second, other_records, work)

    assert second.submissions == []
    _assert_unsubmitted(other_records, error.value.selection)
    assert path.read_text() == "first"
    assert first.journal.manifest_path(0).read_bytes() == manifest
    assert _run(second, first_records, work).disposition == "completed"
    assert second.submissions == []


@pytest.mark.parametrize("existing", ["empty", "nonempty", "symlink", "dangling-symlink"])
def test_existing_workspace_is_never_adopted(tmp_path, existing):
    work = tmp_path / "work"
    work.mkdir()
    records = tmp_path / "records"
    workspace = work / try_name(RECORD, 0)
    content = workspace
    if "symlink" in existing:
        content = tmp_path / "target"
        if existing == "symlink":
            content.mkdir()
        workspace.symlink_to(content, target_is_directory=True)
    else:
        workspace.mkdir()

    if existing in ("nonempty", "symlink"):
        (content / "payload.txt").write_text("previous evidence")
    transport = Writer("replacement")

    with pytest.raises(ReconciliationError, match="already exists.*separate work_dir") as error:
        _run(transport, records, work)

    assert transport.submissions == []
    _assert_unsubmitted(records, error.value.selection)
    if "symlink" in existing:
        assert workspace.is_symlink() and workspace.readlink() == content
    if existing in ("nonempty", "symlink"):
        assert (content / "payload.txt").read_text() == "previous evidence"
        assert [item.name for item in content.iterdir()] == ["payload.txt"]
    elif existing == "empty":
        assert list(content.iterdir()) == []
    else:
        assert not content.exists()


@pytest.mark.parametrize("replace_workspace", [False, True])
def test_submission_retry_checks_recorded_workspace_marker(tmp_path, replace_workspace):
    class Refused(Writer):
        def submit(self, identity, bundle):
            raise SubmissionRefused("injected refusal")

    work = tmp_path / "work"
    records = tmp_path / "records"
    with pytest.raises(SubmissionRefused):
        _run(Refused("unused"), records, work)

    workspace = work / try_name(RECORD, 0)
    transport = Writer("retry")
    if replace_workspace:
        workspace.rename(work / "original")
        workspace.mkdir()
        with pytest.raises(ReconciliationError, match="without ownership evidence"):
            _run(transport, records, work)
        assert list(workspace.iterdir()) == []
        assert transport.submissions == []
    else:
        result = _run(transport, records, work)
        assert result.try_number == 0
        assert Path(result.address("payload")).read_text() == "retry"
