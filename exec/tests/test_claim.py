import json
import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest

import hedloom_exec.attempt as attempt_module
import hedloom_exec.journal as journal_module
from hedloom_exec.attempt import StaleIdentity, accept_for_reuse, launch_or_attach, reconcile
from hedloom_exec.identity import attempt_identity
from hedloom_exec.journal import (
    AttemptJournal, ClaimNotHeld, ConcurrentClaim, JournalError, LAYOUT_VERSION,
)
from hedloom_exec.transport import InProcessTransport


IDENTITY = attempt_identity(computation_digest="claim/one").rendered


def test_the_claim_covers_every_try_at_one_input_set(tmp_path):
    first = AttemptJournal(tmp_path, IDENTITY)
    second = AttemptJournal(tmp_path, IDENTITY)
    with first.claim():
        first.begin_try()
        with pytest.raises(ConcurrentClaim):
            with second.claim():
                second.begin_try()


def test_a_second_controller_cannot_start_a_try_while_one_is_claimed(tmp_path):
    first = AttemptJournal(tmp_path, IDENTITY)
    with first.claim():
        with pytest.raises(ConcurrentClaim):
            launch_or_attach(
                AttemptJournal(tmp_path, IDENTITY),
                InProcessTransport({"work": lambda: 1}),
                {"operation": "work"},
            )


def _process_can_lock(path):
    contender = subprocess.run(
        [
            sys.executable, "-c",
            "import errno, fcntl, sys\n"
            "with open(sys.argv[1], 'r+b') as journal:\n"
            "    try: fcntl.flock(journal, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "    except OSError as error:\n"
            "        if error.errno in (errno.EACCES, errno.EAGAIN): sys.exit(1)\n"
            "        raise\n",
            str(path),
        ],
        capture_output=True, timeout=5,
    )
    assert contender.returncode in (0, 1) and not contender.stderr, contender.stderr
    return contender.returncode == 0


def test_journal_inode_stays_locked_after_tail_repair_reads_and_append(tmp_path, monkeypatch):
    journal = AttemptJournal(tmp_path, IDENTITY)
    with journal.claim():
        number = journal.begin_try()
    before = journal.log_path.read_bytes()
    journal.log_path.write_bytes(before + b'{"seq":')
    observer = AttemptJournal(tmp_path, IDENTITY)
    assert observer.snapshot()[1] == ("incomplete event tail",)

    with journal.claim():
        assert journal.log_path.read_bytes() == before
        assert not _process_can_lock(journal.log_path)
        with pytest.raises(ConcurrentClaim):
            with journal.claim():
                pass

        def unexpected_open(*args, **kwargs):
            pytest.fail("the owner already holds an open journal")

        with monkeypatch.context() as patch:
            patch.setattr(journal, "_open_log", unexpected_open)
            assert journal.exists() and journal.fold().current_try == number
            journal.append("observed", **{"try": number, "state": "running"})
            assert journal.snapshot()[0].observations[-1]["state"] == "running"
        assert observer.fold().observations[-1]["state"] == "running"
        assert not _process_can_lock(journal.log_path)

    assert _process_can_lock(journal.log_path)
    assert list(journal.root.iterdir()) == [journal.log_path]


def test_forked_process_cannot_use_or_release_the_parents_claim(tmp_path):
    journal = AttemptJournal(tmp_path, IDENTITY)
    child_status = 1
    with journal.claim():
        number = journal.begin_try()
        pid = os.fork()
        if pid == 0:
            try:
                journal.append("observed", **{"try": number, "state": "foreign"})
            except ClaimNotHeld:
                child_status = 0
        else:
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == 0
            assert not _process_can_lock(journal.log_path)
            assert journal.fold().observations == ()
    if pid == 0:
        os._exit(child_status)
    assert _process_can_lock(journal.log_path)


def test_short_write_releases_the_claim_and_can_be_repaired(tmp_path, monkeypatch):
    journal = AttemptJournal(tmp_path, IDENTITY)
    with journal.claim():
        number = journal.begin_try()
    before = journal.log_path.read_bytes()
    write = os.write

    def short_write(descriptor, payload):
        return write(descriptor, payload[:len(payload) // 2])

    with monkeypatch.context() as patch:
        patch.setattr(journal_module.os, "write", short_write)
        with pytest.raises(OSError, match="short attempt journal write"):
            with journal.claim():
                journal.append("observed", **{"try": number, "state": "partial"})

    assert _process_can_lock(journal.log_path)
    assert journal.snapshot()[1] == ("incomplete event tail",)
    with journal.claim():
        assert journal.log_path.read_bytes() == before
        journal.append("observed", **{"try": number, "state": "recovered"})
    assert journal.fold().observations == ({"state": "recovered"},)


def test_validation_failure_releases_the_journal_inode(tmp_path):
    journal = AttemptJournal(tmp_path, IDENTITY)
    with journal.claim():
        journal.begin_try()
    with journal.log_path.open("ab") as stream:
        stream.write(b"{corrupt\n")

    with pytest.raises(JournalError, match="malformed journal line"):
        with journal.claim():
            pytest.fail("invalid evidence must be refused before entering the claim")
    assert _process_can_lock(journal.log_path)


def test_replaced_log_refuses_claimed_reads_and_writes(tmp_path):
    journal = AttemptJournal(tmp_path, IDENTITY)
    with journal.claim():
        number = journal.begin_try()
        original = journal.log_path.rename(tmp_path / "original")
        before = original.read_bytes()
        journal.log_path.write_bytes(before)
        with pytest.raises(JournalError, match="journal was replaced"):
            journal.fold()
        with pytest.raises(JournalError, match="journal was replaced"):
            journal.append("observed", **{"try": number, "state": "replacement"})
        assert journal.log_path.read_bytes() == original.read_bytes() == before
    assert _process_can_lock(original) and _process_can_lock(journal.log_path)


def test_a_crash_between_tries_leaves_the_record_readable(tmp_path):
    journal = AttemptJournal(tmp_path, IDENTITY)
    with journal.claim():
        zero = journal.begin_try()
        journal.publish_terminal(try_number=zero, outcome="failed", manifest={})
    state = AttemptJournal(tmp_path, IDENTITY).fold()
    assert state.current_try == 0
    assert state.outcome == "failed"


def test_stale_identity_still_refuses_a_record_created_from_other_inputs(tmp_path):
    transport = InProcessTransport({"work": lambda: 1})
    journal = AttemptJournal(tmp_path, IDENTITY)
    launch_or_attach(journal, transport, {"operation": "work", "inputs": {"a": 1}})
    with pytest.raises(StaleIdentity):
        launch_or_attach(
            AttemptJournal(tmp_path, IDENTITY),
            transport,
            {"operation": "work", "inputs": {"a": 2}},
        )


def test_accept_for_reuse_holds_the_claim(tmp_path, monkeypatch):
    transport = InProcessTransport({"work": lambda: (_ for _ in ()).throw(ValueError("x"))})
    journal = AttemptJournal(tmp_path, IDENTITY)
    launch_or_attach(journal, transport, {"operation": "work"})
    reconcile(journal, transport)
    original = journal.append

    def checked(event, **data):
        assert journal._claim_held
        return original(event, **data)

    monkeypatch.setattr(journal, "append", checked)
    accept_for_reuse(journal, reason="inspected")


def test_an_unwritable_workspace_does_not_lose_terminal_publication(tmp_path, monkeypatch):
    transport = InProcessTransport({"work": lambda: 7})
    journal = AttemptJournal(tmp_path, IDENTITY)
    launch_or_attach(journal, transport, {"operation": "work"})

    def refuse(*_args, **_kwargs):
        raise PermissionError("workspace is read-only")

    monkeypatch.setattr(attempt_module, "write_diagnostics", refuse)
    state = reconcile(journal, transport)
    assert state.outcome == "succeeded"
    assert journal.read_manifest()["result"]["diagnostics_error"].startswith(
        "PermissionError:"
    )


def test_a_new_record_becomes_visible_with_its_header_already_in_it(
    tmp_path, monkeypatch
):
    """The journal is published in one link with its complete header."""

    published = {}
    link = os.link

    def watched(source, destination):
        assert Path(source).parent == Path(destination).parent
        assert not Path(destination).exists()
        published["staged"] = json.loads(Path(source).read_text())
        return link(source, destination)

    monkeypatch.setattr(journal_module.os, "link", watched)
    identity = attempt_identity(computation_digest="p/atomic").rendered
    journal = AttemptJournal(tmp_path, identity)

    with journal.claim():
        pass

    assert published["staged"] == json.loads(journal.log_path.read_text())
    assert published["staged"]["layout_version"] == LAYOUT_VERSION
    assert not list(tmp_path.glob(".*partial*")), "staging must not be left behind"


def test_concurrent_callers_are_refused_by_name_not_by_a_missing_layout(tmp_path):
    """Every loser meets a claimed record, never one still being built."""

    identity = attempt_identity(computation_digest="p/racing").rendered
    entered = []
    refusals = []

    def contend():
        try:
            with AttemptJournal(tmp_path, identity).claim():
                entered.append(1)
        except Exception as error:
            refusals.append(error)

    threads = [threading.Thread(target=contend) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert entered, "at least one caller must reach the record"
    assert all(isinstance(item, ConcurrentClaim) for item in refusals), (
        f"unexpected refusals: {sorted({type(i).__name__ for i in refusals})}"
    )
    assert (tmp_path / f"{identity}.jsonl").is_file()


def test_racing_publication_preserves_the_existing_file(tmp_path, monkeypatch):
    journal = AttemptJournal(tmp_path, IDENTITY)
    link = os.link
    foreign = b"previous evidence\n"

    def competing_link(source, destination):
        Path(destination).write_bytes(foreign)
        link(source, destination)

    monkeypatch.setattr(journal_module.os, "link", competing_link)
    with pytest.raises(JournalError, match="no recognised layout"):
        with journal.claim():
            pytest.fail("the existing file must not be adopted")
    assert journal.log_path.read_bytes() == foreign
    assert list(tmp_path.iterdir()) == [journal.log_path]


def test_a_flat_file_without_a_header_is_refused(tmp_path):
    identity = attempt_identity(computation_digest="p/ancient").rendered
    journal = AttemptJournal(tmp_path, identity)
    journal.log_path.write_text('{"seq": 0, "event": "created", "data": {}}\n')

    with pytest.raises(JournalError, match="no recognised layout"):
        with journal.claim():
            pass
