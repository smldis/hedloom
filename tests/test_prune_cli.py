import json
from dataclasses import replace
from pathlib import Path
import subprocess
import sys
import time

import pytest

from hedloom.cli import main
from hedloom import Reproducibility, RunHistory, Site, artifact, file, operation, parameter, runtime, study
from hedloom.history import validate_history_domain
from hedloom_exec.attempt import _bundle_for_try
from hedloom_exec.identity import attempt_identity, try_name
from hedloom_exec.journal import AttemptJournal


def _site_and_record(tmp_path, *, shared=False):
    work = tmp_path / "work"
    root = work if shared else tmp_path / "records"
    identity = attempt_identity(computation_digest="plan/point").rendered
    journal = AttemptJournal(root, identity)
    with journal.claim():
        number = journal.begin_try()
        prepared, evidence = _bundle_for_try(
            journal, {}, number, work_dir=work, previous_workspace=None,
        )
        journal.append(
            "created",
            **{"try": number, "operation": "work", "input_digest": "digest"},
        )
        journal.append("submit_intent", **{"try": number, "workspace": evidence})
        journal.publish_terminal(try_number=number, outcome="failed", manifest={})
    workspace = Path(prepared["workdir"])
    (workspace / "result").write_bytes(b"12345")
    (workspace / "stdout.log").write_text("standard output")
    (workspace / "stderr.log").write_text("standard error")
    profile = tmp_path / "site.toml"
    records_setting = "" if shared else f'records_dir = "{root}"'
    profile.write_text(
        f"""
[study]
{records_setting}
work_dir = "{work}"

[retention]
floor = "0s"

[[retention.rule]]
name = "failures"
outcome = ["failed"]
"""
    )
    return profile, journal, workspace


def test_prune_is_a_dry_run_without_apply(tmp_path, capsys):
    profile, _journal, workspace = _site_and_record(tmp_path)
    assert main(["prune", "--site", str(profile)]) == 0
    assert workspace.exists()
    assert "1 candidate" in capsys.readouterr().out


@pytest.mark.parametrize("shared", [False, True])
def test_prune_apply_removes_the_surveyed_workspace(tmp_path, shared):
    profile, journal, workspace = _site_and_record(tmp_path, shared=shared)
    assert main(["prune", "--site", str(profile), "--apply"]) == 0
    assert not workspace.exists()
    assert journal.log_path.is_file()
    assert any(event.event == "workspace_removed" for event in journal.events())


def test_prune_apply_preserves_logs_when_the_rule_opts_in(tmp_path):
    profile, _journal, workspace = _site_and_record(tmp_path)
    with profile.open("a") as settings:
        settings.write("keep_logs = true\n")

    assert main(["prune", "--site", str(profile), "--apply"]) == 0
    assert not (workspace / "result").exists()
    assert (workspace / "stdout.log").read_text() == "standard output"
    assert (workspace / "stderr.log").read_text() == "standard error"


def test_prune_refuses_while_a_run_can_use_the_work_root(tmp_path, capsys):
    payload_kind = "prune-consumer-payload"

    @operation(outputs={"payload": file("payload.txt", kind=payload_kind)})
    def write(out):
        out.payload.write_text("data")

    @operation(
        inputs={"payload": artifact(payload_kind)},
        config={"barrier": parameter(str)},
    )
    def keep_reading(payload, *, barrier):
        release = Path(barrier)
        release.with_suffix(".entered").touch()
        deadline = time.monotonic() + 15
        while not release.exists():
            if time.monotonic() > deadline:
                raise TimeoutError("consumer test barrier")
            time.sleep(0.01)
        assert Path(payload).read_text() == "data"

    @study
    def subject(barrier):
        payload = write.named("write")()
        if barrier:
            keep_reading(payload, barrier=barrier)
        return payload

    profile = tmp_path / "site.toml"
    profile.write_text(
        '[study]\nrecords_dir = "records"\nwork_dir = "records/work"\nruns_dir = "runs"\n'
        '[retention]\nfloor = "0s"\n'
        '[[retention.rule]]\nname = "successes"\noutcome = ["succeeded"]\nkeep_logs = false\n'
    )
    site = Site.from_file(profile)
    reproducibility = Reproducibility(enabled=False)
    command = ["prune", "--site", str(profile), "--json"]
    release = tmp_path / "release"
    with runtime(site) as live:
        old = live.submit(subject(""), name="old", reproducibility=reproducibility).wait(15)
        old_path = Path(old.value)
        validate_history_domain(site.records_dir, site.runs_dir, site.work_dir)
    active_site = replace(site, work_dir=str(tmp_path / "other-work"))
    with runtime(active_site) as live:
        active = live.submit(
            subject(str(release)), name="active", reproducibility=reproducibility,
        )
        try:
            deadline = time.monotonic() + 10
            while not release.with_suffix(".entered").exists():
                if time.monotonic() > deadline:
                    pytest.fail(f"consumer did not enter: {active.snapshot()}")
                time.sleep(0.01)
            assert main(command) == 0
            preview = json.loads(capsys.readouterr().out)
            assert preview["candidates"][0]["would_recompute"] is True
            assert main([*command, "--apply"]) == 2
            assert "work root is busy" in capsys.readouterr().err
            assert old_path.is_file()
        finally:
            release.touch()
        finished = active.wait(15)
        assert finished.succeeded and finished["write"].reused

    assert main([*command, "--record", old["write"].record, "--apply"]) == 0
    applied = json.loads(capsys.readouterr().out)
    assert applied["removed"][0]["would_recompute"] is True
    assert not old_path.exists()


def test_pending_removal_blocks_workspace_path_and_logs(tmp_path, capsys, monkeypatch):
    from hedloom_exec import prune

    @operation(outputs={"payload": file("payload.txt")})
    def write(out):
        out.payload.write_text("data")

    @study
    def subject():
        return write.named("write")()

    profile = tmp_path / "site.toml"
    profile.write_text(
        '[study]\nwork_dir = "work"\nruns_dir = "runs"\n'
        '[retention]\nfloor = "0s"\n'
        '[[retention.rule]]\nname = "successes"\noutcome = ["succeeded"]\nkeep_logs = false\n'
    )
    site = Site.from_file(profile)
    with runtime(site) as live:
        result = live.submit(subject(), name="saved", reproducibility=Reproducibility(enabled=False)).wait(15)
    payload = Path(result.value)
    removal = ["prune", "--site", str(profile), "--apply"]

    def fail_remove(*args, **kwargs):
        raise OSError("injected removal failure")

    with monkeypatch.context() as patch:
        patch.setattr(prune, "_remove_workspace", fail_remove)
        assert main(removal) == 2
    assert "injected removal failure" in capsys.readouterr().err
    assert payload.is_file()
    history = RunHistory(site.runs_dir)
    assert history.invocation(result.run_id, "write").workspace_status == "removal-pending"
    location = [result.run_id, "--runs-dir", site.runs_dir, "--invocation", "write"]
    assert main(["runs", "path", *location, "--workspace"]) == 2
    assert "removal-pending" in capsys.readouterr().err
    assert main(["logs", *location]) == 2
    assert "removal-pending" in capsys.readouterr().err

    assert main(removal) == 0
    assert not payload.exists()
    assert history.invocation(result.run_id, "write").workspace_status == "reclaimed"


def test_prune_cli_uses_work_dir_for_record_selection(tmp_path, capsys):
    _profile, journal, workspace = _site_and_record(tmp_path, shared=True)
    assert main(["prune", "--work-dir", str(workspace.parent), "--failed",
                 "--record", journal.identity, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["records_dir"] == str(workspace.parent)


def test_prune_json_is_machine_readable(tmp_path, capsys):
    profile, journal, _workspace = _site_and_record(tmp_path)
    assert main(["prune", "--site", str(profile), "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["candidates"][0]["identity"] == journal.identity
    assert data["keep_latest"] == 0


def test_revision_retention_refuses_incomplete_history(tmp_path, capsys):
    profile, journal, workspace = _site_and_record(tmp_path, shared=True)
    command = ["prune", "--site", str(profile), "--keep-latest", "1"]
    assert main(command) == 2
    assert "runs_dir" in capsys.readouterr().err
    profile.write_text(profile.read_text().replace("[study]", '[study]\nruns_dir = "runs"'))
    assert main([*command, "--apply"]) == 2
    assert "cannot acquire revision maintenance gate" in capsys.readouterr().err
    assert workspace.exists()
    assert not any(event.event == "workspace_removed" for event in journal.events())


def test_revision_apply_holds_history_gate_and_keeps_latest_distinct_revision(tmp_path, capsys, monkeypatch):
    from hedloom import revisions
    from hedloom.history import _REVISION_GATE_LOCKS
    from hedloom_exec import prune

    @operation(config={"revision": parameter(str)})
    def spend(out, *, revision):
        Path(out, "trace").write_text(revision)
        raise ValueError("deliberate failure")

    @study
    def subject(revision):
        spend.named("leaf")(revision=revision)

    profile = tmp_path / "site.toml"
    profile.write_text(
        '[study]\nwork_dir = "work"\nruns_dir = "runs"\n'
        '[retention]\nfloor = "0s"\nkeep_latest = 1\n'
    )
    site = Site.from_file(profile)
    with runtime(site) as live:
        first, other, latest = [
            live.submit(subject(revision), name=name,
                        reproducibility=Reproducibility(enabled=False)).wait()["leaf"]
            for revision, name in (("A", "first"), ("B", "other"), ("A", "latest"))
        ]
    assert first.record == latest.record and first.try_number != latest.try_number
    assert other.record != first.record
    old_selections = {(item.record, item.try_number) for item in (first, other)}
    command = ["prune", "--site", str(profile), "--failed", "--json"]
    assert main(command) == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["keep_latest"] == 1
    assert {(item["identity"], item["try"]) for item in preview["candidates"]} == old_selections
    assert {(item["identity"], item["try"], item["reason"]) for item in preview["skipped"]} == {
        (latest.record, latest.try_number, "revision"),
    }

    project = revisions.revision_projection
    remove = prune._remove_workspace
    unreferenced = []

    def project_then_add_direct_try(*args):
        assert _REVISION_GATE_LOCKS.get()
        projection = project(*args)
        journal = AttemptJournal(site.records_dir, latest.record)
        with journal.claim():
            number = journal.begin_try()
            journal.publish_terminal(try_number=number, outcome="failed", manifest={})
        trace = Path(site.work_dir) / try_name(latest.record, number) / "trace"
        trace.parent.mkdir()
        trace.write_text("direct attempt")
        unreferenced.append(trace)
        return projection

    def remove_under_gate(*args, **kwargs):
        assert _REVISION_GATE_LOCKS.get()
        return remove(*args, **kwargs)

    monkeypatch.setattr(revisions, "revision_projection", project_then_add_direct_try)
    monkeypatch.setattr(prune, "_remove_workspace", remove_under_gate)
    assert main([*command, "--apply"]) == 0
    applied = json.loads(capsys.readouterr().out)
    assert {(item["identity"], item["try"]) for item in applied["removed"]} == old_selections
    assert unreferenced[0].read_text() == "direct attempt"
    assert (Path(site.work_dir) / try_name(latest.record, latest.try_number) / "trace").read_text() == "A"


def test_cli_selection_overrides_site_rules(tmp_path, capsys):
    profile, _journal, workspace = _site_and_record(tmp_path)
    assert main(["prune", "--site", str(profile),
                 "--outcome", "succeeded"]) == 0
    assert workspace.exists()
    assert "0 candidate" in capsys.readouterr().out


def test_cli_can_restrict_to_one_record(tmp_path, capsys):
    profile, journal, workspace = _site_and_record(tmp_path)
    assert main(
        ["prune", "--site", str(profile), "--record", journal.identity[:16]]
    ) == 0
    assert "1 candidate" in capsys.readouterr().out
    assert workspace.exists()


def test_cli_refuses_a_record_selector_that_matches_nothing(tmp_path, capsys):
    """Better to refuse than to survey everything under a typo."""

    profile, _journal, _workspace = _site_and_record(tmp_path)
    assert main(["prune", "--site", str(profile), "--record", "hedloom-00"]) == 2
    assert "no record matches" in capsys.readouterr().err


def test_the_module_entry_point_runs_the_cli_rather_than_exiting_silently():
    """`python -m hedloom.cli` must do something, not import and exit zero."""

    finished = subprocess.run(
        [sys.executable, "-m", "hedloom.cli", "--help"],
        capture_output=True, text=True, check=False,
        env={"PYTHONPATH": ":".join(sys.path)},
    )
    assert finished.returncode == 0
    assert "prune" in finished.stdout
