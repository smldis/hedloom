import json

import pytest

from hedloom_exec.identity import attempt_identity
from hedloom_exec.journal import AttemptJournal, ClaimNotHeld, JournalError, LAYOUT_VERSION


IDENTITY = attempt_identity(computation_digest="journal/test").rendered


def journal(tmp_path):
    return AttemptJournal(tmp_path, IDENTITY)


def test_fresh_record_folds_to_unsubmitted(tmp_path):
    state = journal(tmp_path).fold()
    assert state.phase == "unsubmitted"
    assert state.current_try is None
    assert state.events == ()


def test_a_new_record_has_an_identity_bound_header_and_no_events(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        assert json.loads(log.log_path.read_text()) == {
            "format": "hedloom-attempt-journal",
            "identity": IDENTITY,
            "layout_version": LAYOUT_VERSION,
        }
        assert not (log.directory / "layout").exists()
        assert log.events() == ()
        assert log.snapshot()[1] == ()
        assert not log.exists()
        assert tuple(AttemptJournal.discover(tmp_path)) == ()


def test_a_recognised_record_reads(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        log.begin_try()
    assert log.fold().current_try == 0


def test_a_preexisting_empty_directory_without_a_layout_is_foreign(tmp_path):
    (tmp_path / IDENTITY).mkdir()
    with pytest.raises(JournalError, match="layout"):
        with journal(tmp_path).claim():
            pass


@pytest.mark.parametrize(
    ("header", "message"),
    [
        ("", "layout header"),
        ("{}\n", "layout header"),
        ('{"format":', "layout header"),
        (
            json.dumps({"format": "hedloom-attempt-journal", "layout_version": 4}) + "\n",
            "unsupported layout 4",
        ),
        (
            json.dumps({
                "format": "hedloom-attempt-journal",
                "identity": "hedloom-" + "0" * 20,
                "layout_version": LAYOUT_VERSION,
            }) + "\n",
            "header identity",
        ),
    ],
)
def test_a_bad_header_is_refused_without_writing(tmp_path, header, message):
    log = journal(tmp_path)
    log.directory.mkdir()
    log.log_path.write_text(header)
    with pytest.raises(JournalError, match=message):
        log.fold()
    with pytest.raises(JournalError, match=message):
        with log.claim():
            pass
    assert not (log.directory / "claim.lock").exists()
    assert log.log_path.read_text() == header


@pytest.mark.parametrize("layout", [1, 2])
def test_legacy_record_is_refused_and_preserved(tmp_path, layout):
    log = journal(tmp_path)
    log.directory.mkdir()
    (log.directory / "layout").write_text(f"{layout}\n")
    log.log_path.write_text('{"seq": 0, "event": "try_started"}\n')
    standing = log.directory / "standing.json"
    standing.write_text('{"try": 0, "outcome": "succeeded"}\n')

    with pytest.raises(JournalError, match="layout header"):
        log.read_manifest()
    with pytest.raises(JournalError, match="layout header"):
        with log.claim():
            pass
    assert not (log.directory / "claim.lock").exists()
    assert log.log_path.read_text() == '{"seq": 0, "event": "try_started"}\n'
    assert (log.directory / "layout").read_text() == f"{layout}\n"
    assert standing.read_text() == '{"try": 0, "outcome": "succeeded"}\n'


@pytest.mark.parametrize("symlink", ["record", "log"])
def test_a_symlinked_record_or_header_is_refused(tmp_path, symlink):
    log = journal(tmp_path / "records")
    with log.claim():
        log.begin_try()
    target = log.directory if symlink == "record" else log.log_path
    outside = target.rename(tmp_path / "outside")
    target.symlink_to(outside, target_is_directory=symlink == "record")
    with pytest.raises(JournalError):
        log.fold()
    with pytest.raises(JournalError):
        with log.claim():
            pass


def test_events_are_append_only_and_sequenced_across_tries(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        zero = log.begin_try()
        log.append("created", **{"try": zero, "operation": "simulate"})
        log.append("submit_intent", **{"try": zero, "transport": "fake"})
        log.publish_terminal(try_number=zero, outcome="failed", manifest={})
        one = log.begin_try()
        log.append("submit_intent", **{"try": one, "transport": "fake"})
    assert [event.seq for event in log.events()] == list(range(len(log.events())))
    assert [item.number for item in log.fold().tries] == [0, 1]


def test_fold_reports_the_latest_trys_phase_and_outcome(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        zero = log.begin_try()
        log.publish_terminal(try_number=zero, outcome="failed", manifest={})
        one = log.begin_try()
        log.append("submit_intent", **{"try": one, "transport": "fake"})
    state = log.fold()
    assert state.current_try == 1
    assert state.phase == "intended"
    assert state.outcome is None
    assert state.tries[0].outcome == "failed"


def test_fold_attributes_every_event_to_its_try(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        zero = log.begin_try()
        log.append("observed", **{"try": zero, "state": "running"})
        log.publish_terminal(try_number=zero, outcome="failed", manifest={})
        one = log.begin_try()
        log.append("observed", **{"try": one, "state": "pending"})
    assert log.fold().tries[0].observations == ({"state": "running"},)
    assert log.fold().tries[1].observations == ({"state": "pending"},)


def test_fold_of_a_single_try_record_projects_current_state(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        number = log.begin_try()
        log.append("submit_intent", **{"try": number, "transport": "fake"})
        log.append("submit_receipt", **{"try": number, "handle": {"job_id": "42"}})
    state = log.fold()
    assert state.phase == "submitted"
    assert state.handle == {"job_id": "42"}


def test_a_new_trys_intent_resets_the_phase(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        zero = log.begin_try()
        log.publish_terminal(try_number=zero, outcome="failed", manifest={})
        one = log.begin_try()
        log.append("submit_intent", **{"try": one, "transport": "fake"})
    assert log.fold().phase == "intended"


def test_terminal_event_commits_manifest_and_promotion_together(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        number = log.begin_try()
        document = log.publish_terminal(
            try_number=number, outcome="succeeded", manifest={"value": 3}
        )
    assert document["outcome"] == "succeeded"
    assert document["result"] == {"value": 3}
    assert log.read_manifest() == document
    terminal = log.events()[-1]
    assert terminal.event == "terminal"
    assert terminal.data["promote"] is True
    assert terminal.data["manifest"] == document
    assert not (log.directory / "manifest").exists()
    assert not (log.directory / "standing.json").exists()


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        ("manifest", "attempt", "another record"),
        ("manifest", "try", False),
        ("manifest", "try", 1),
        ("manifest", "outcome", "failed"),
        ("manifest", "published_at", None),
        ("manifest", "result", []),
        ("terminal", "outcome", "unknown"),
        ("terminal", "promote", False),
        ("terminal", "promote", 1),
        ("terminal", "manifest", "manifest/0.json"),
    ],
)
def test_fold_refuses_invalid_terminal_evidence(tmp_path, section, field, value):
    log = journal(tmp_path)
    with log.claim():
        number = log.begin_try()
        document = {
            "attempt": log.identity,
            "try": number,
            "outcome": "succeeded",
            "published_at": "2026-01-01T00:00:00+00:00",
            "result": {},
        }
        terminal = {
            "try": number, "outcome": "succeeded", "manifest": document, "promote": True,
        }
        (document if section == "manifest" else terminal)[field] = value
        log.append("terminal", **terminal)
    with pytest.raises(JournalError, match="invalid terminal evidence"):
        log.read_manifest()


def test_publication_leaves_no_partial_file(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        number = log.begin_try()
        log.publish_terminal(try_number=number, outcome="failed", manifest={"error": "boom"})
    assert not tuple(log.directory.rglob("*.partial"))


def test_unknown_events_and_outcomes_are_refused(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        number = log.begin_try()
        with pytest.raises(JournalError):
            log.append("invented_event", **{"try": number})
        with pytest.raises(JournalError):
            log.publish_terminal(try_number=number, outcome="mostly_fine", manifest={})


def test_malformed_journal_lines_are_reported_not_ignored(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        log.begin_try()
    with open(log.log_path, "a", encoding="utf-8") as handle:
        handle.write("{not json\n")
    with pytest.raises(JournalError):
        log.fold()
    saved = log.log_path.read_bytes()
    with pytest.raises(JournalError):
        with log.claim():
            pass
    assert log.log_path.read_bytes() == saved


def test_reacquiring_claim_refreshes_sequence_and_repairs_only_torn_tail(tmp_path):
    log = journal(tmp_path)
    with log.claim():
        header = log.log_path.read_bytes()
        number = log.begin_try()
    another = journal(tmp_path)
    with another.claim():
        another.append("observed", **{"try": number, "state": "running"})
    with log.log_path.open("ab") as stream:
        stream.write(b'{"seq":2, "event":')

    snapshot, diagnostics = log.snapshot()
    assert snapshot.observations == ({"state": "running"},)
    assert diagnostics == ("incomplete event tail",)
    with pytest.raises(JournalError, match="incomplete event tail"):
        log.fold()
    with log.claim():
        log.append("observed", **{"try": number, "state": "done"})
    assert [event.seq for event in log.events()] == [0, 1, 2]
    assert log.fold().observations[-1] == {"state": "done"}
    assert log.log_path.read_bytes().startswith(header)


def test_withdrawing_reuse_requires_the_claim_and_terminal_evidence(tmp_path):
    log = journal(tmp_path)
    with pytest.raises(ClaimNotHeld, match="withdraw reuse"):
        log.withdraw_reuse(0)
    with log.claim():
        number = log.begin_try()
        with pytest.raises(JournalError, match="not terminal"):
            log.withdraw_reuse(number)
