from pathlib import Path

from hedloom import RunHistory, Site, file, operation, run_study, study
from hedloom_exec.journal import AttemptJournal


@operation(outputs={"payload": file("payload.txt")})
def _write_payload(out):
    if Path(out).name.endswith("-0"):
        out.payload.write_bytes(b"partial output from attempt 0\n")
        raise RuntimeError("injected first-attempt failure")
    out.payload.write_bytes(b"complete output from the retry\n")


@study(name="tests.attempt-isolation")
def _subject():
    return {"payload": _write_payload.named("write")()}


def test_retry_retains_the_original_failure_and_reuses_the_success(tmp_path):
    site = Site.local(tmp_path / "store")
    subject = _subject()
    history = RunHistory(site.runs_dir)

    failed = run_study(subject, site=site, name="first")
    failed_invocation = history.invocation(failed.run_id, "write")
    assert not failed.succeeded
    assert failed_invocation.run_reported_outcome == "failed"
    assert failed_invocation.selected_execution_state == "failed"
    assert "injected first-attempt failure" in failed_invocation.error
    assert failed_invocation.try_number == 0
    original_workspace = Path(failed_invocation.workspace)
    assert original_workspace.name == f"{failed_invocation.record}-0"
    original_file = original_workspace / "payload.txt"
    original_payload = original_file.read_bytes()
    assert original_payload == b"partial output from attempt 0\n"
    journal = AttemptJournal(site.records_dir, failed_invocation.record)
    original_record = journal.log_path.read_bytes()
    original_manifest = journal.read_manifest(0)
    assert original_manifest["outcome"] == "failed"

    retry = run_study(subject, site=site, name="retry")
    reused = run_study(subject, site=site, name="reused")
    retry_invocation = history.invocation(retry.run_id, "write")
    reused_invocation = history.invocation(reused.run_id, "write")

    assert retry.succeeded and reused.succeeded
    assert retry_invocation.record == reused_invocation.record == failed_invocation.record
    assert retry_invocation.try_number == reused_invocation.try_number == 1
    assert retry_invocation.disposition == "claimed"
    assert reused_invocation.disposition == "reused"
    assert retry_invocation.workspace == reused_invocation.workspace
    assert Path(retry_invocation.workspace).name == f"{failed_invocation.record}-1"
    assert Path(retry.value).read_bytes() == b"complete output from the retry\n"
    assert reused.value == retry.value

    assert original_file.read_bytes() == original_payload
    assert journal.log_path.read_bytes().startswith(original_record)
    assert journal.read_manifest(0) == original_manifest
    assert history.invocation(failed.run_id, "write") == failed_invocation
    assert history.read_run(failed.run_id).run_reported_outcome == "failed"
