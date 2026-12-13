import json
import subprocess
import sys

import pytest

from hedloom.cli import main
from hedloom_exec.identity import attempt_identity, try_name
from hedloom_exec.journal import AttemptJournal


def _site_and_record(tmp_path, *, shared=False):
    work = tmp_path / "work"
    root = work if shared else tmp_path / "records"
    identity = attempt_identity(computation_digest="plan/point").rendered
    journal = AttemptJournal(root, identity)
    with journal.claim():
        number = journal.begin_try()
        journal.append(
            "created",
            **{"try": number, "operation": "work", "input_digest": "digest"},
        )
        journal.publish_terminal(try_number=number, outcome="failed", manifest={})
    workspace = work / try_name(identity, number)
    workspace.mkdir(parents=True)
    (workspace / "result").write_bytes(b"12345")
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
keep_latest = 0
keep_logs = false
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
