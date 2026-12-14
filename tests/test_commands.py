"""Public CLI entry points for authored studies and saved invocation evidence."""

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from hedloom import RunHistory
from hedloom.cli import main
from hedloom_exec.journal import AttemptJournal


PROJECT = Path(__file__).resolve().parents[1]
SOURCES = ("src", "flow/src", "exec/src", "run/src")


def cli(cwd, *arguments):
    env = os.environ | {
        "PYTHONPATH": os.pathsep.join(str(PROJECT / path) for path in SOURCES),
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    return subprocess.run(
        [sys.executable, "-m", "hedloom.cli", *arguments],
        cwd=cwd,
        env=env,
        text=True,
        capture_output=True,
        timeout=30,
    )


@pytest.fixture
def study_file(tmp_path):
    authored = tmp_path / "study files"
    authored.mkdir()
    (authored / "values.py").write_text("ANSWER = 42\n")
    (authored / "borrowed.txt").write_text("external payload")
    path = authored / "demo.py"
    path.write_text(
        """\
from pathlib import Path
import sys

from hedloom import file, flow, located, operation, parameter, returned, shell, stdout, study
from values import ANSWER


@operation(
    config={"fail": parameter(bool)},
    outputs={"value": returned()},
)
def answer(*, fail):
    if fail:
        raise ValueError("the operation failed deliberately")
    Path("body-ran").touch()
    return {"value": ANSWER}


@study(name="demo")
def demo(fail=False):
    return answer.named("answer")(fail=fail)


def fail():
    return demo(fail=True)


@operation(outputs={"transcript": stdout()})
def talk():
    return shell(
        sys.executable, "-c",
        "import sys; print('standard output'); print('standard error', file=sys.stderr)",
    )


@operation(outputs={"outside": file(external=True, identity="content"), "null_value": returned()})
def evidence():
    return {"outside": located(Path(__file__).with_name("borrowed.txt")), "null_value": None}


@operation(outputs={"owned": file("owned.txt")})
def write_owned(out):
    Path(out.owned).write_text("owned payload")


@study(name="evidence")
def inspectable():
    logged = talk.named("talk")()
    outputs = evidence.named("evidence")()
    return {
        "transcript": logged, "borrowed": outputs.outside, "null_value": outputs.null_value,
        "owned": write_owned.named("write-owned")(),
    }


@flow
def nested(fail=False):
    return answer.named("answer")(fail=fail)


@study(name="comparison")
def comparison(revise=False):
    nested.named("one/scope")(fail=revise)
    return nested.named("new" if revise else "old")()


def revised():
    return comparison(revise=True)


if __name__ == "__main__":
    raise AssertionError("CLI import must leave the script entry point guarded")
"""
    )
    return path


def test_plan_previews_a_study_without_submitting_work(tmp_path, study_file):
    result = cli(tmp_path, "plan", f"{study_file.relative_to(tmp_path)}:demo")

    assert result.returncode == 0, result.stderr
    assert "study demo" in result.stdout
    assert "1 invocations" in result.stdout
    assert "answer" in result.stdout
    assert not (tmp_path / "work").exists()
    assert not (tmp_path / "runs").exists()
    assert not (tmp_path / "body-ran").exists()


def test_run_and_explain_report_the_exact_reused_attempt(tmp_path, study_file):
    first = cli(tmp_path, "run", f"{study_file}:demo")
    second = cli(tmp_path, "run", f"{study_file}:demo")

    assert first.returncode == second.returncode == 0, (first.stderr, second.stderr)
    assert "demo.1  succeeded" in first.stdout
    assert "demo.2  succeeded" in second.stdout
    assert "reused" in second.stdout

    runs_dir = tmp_path / "runs"
    history = RunHistory(runs_dir)
    one = history.invocation("demo.1", "answer")
    two = history.invocation("demo.2", "answer")
    assert (one.record, one.try_number) == (two.record, two.try_number)
    assert one.record and one.try_number == 0
    assert history.outputs("demo.2")["output"]["value"] == 42

    explained = cli(tmp_path, "explain", "demo.2", "--invocation", "answer")
    assert explained.returncode == 0, explained.stderr
    assert "Run-reported outcome: succeeded (reused)" in explained.stdout
    assert f"Selected attempt: {one.record}#0" in explained.stdout
    assert f"Journal: {tmp_path / 'work' / (one.record + '.jsonl')}" in explained.stdout

    diff = cli(tmp_path, "diff", "demo.1", "demo.2")
    assert diff.returncode == 0, diff.stderr
    assert f"demo.1  succeeded (claimed)  selection {one.record}#0" in diff.stdout
    assert f"demo.2  succeeded (reused)  selection {one.record}#0" in diff.stdout
    assert "Same selected attempt" in diff.stdout

    missing = cli(tmp_path, "explain", "demo.2", "--invocation", "ans")
    assert missing.returncode == 2
    assert missing.stdout == ""
    assert "no invocation at 'ans'" in missing.stderr

    incomplete_id = cli(tmp_path, "explain", "demo", "--invocation", "answer")
    assert incomplete_id.returncode == 2
    assert incomplete_id.stdout == ""


def test_run_failure_and_explanation_with_explicit_storage(tmp_path, study_file):
    profile = tmp_path / "site" / "profile.toml"
    profile.parent.mkdir()
    profile.write_text(
        '[study]\nrecords_dir = "records"\nwork_dir = "work"\nruns_dir = "runs"\n'
    )
    failed = cli(
        tmp_path, "run", f"{study_file}:fail", "--site", str(profile), "--name", "sample"
    )
    assert failed.returncode == 1, (failed.stdout, failed.stderr)
    assert "sample.1  failed" in failed.stdout
    assert not (tmp_path / "work").exists()
    assert not (tmp_path / "runs").exists()

    history = RunHistory(profile.parent / "runs")
    selected = history.invocation("sample.1", "answer")
    assert selected.run_reported_outcome == "failed"
    assert selected.record and selected.try_number == 0
    shutil.rmtree(profile.parent / "records")
    shutil.rmtree(profile.parent / "work")
    from_profile = cli(
        tmp_path, "explain", "sample.1", "--invocation", "answer", "--site", str(profile)
    )
    from_directory = cli(
        tmp_path, "explain", "sample.1", "--invocation", "answer",
        "--runs-dir", str(profile.parent / "runs"),
    )
    assert from_profile.returncode == from_directory.returncode == 0
    assert from_profile.stdout == from_directory.stdout
    assert "Run-reported outcome: failed" in from_profile.stdout
    assert f"Selected attempt: {selected.record}#0" in from_profile.stdout
    assert "the operation failed deliberately" in from_profile.stdout

    outputs = cli(tmp_path, "outputs", "sample.1", "--site", str(profile))
    assert outputs.returncode == 0, outputs.stderr
    assert outputs.stdout == "'output'  unavailable\n"


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ("demo.py", "PATH.py:FACTORY"),
        ("missing.py:make", "existing .py file"),
        ("demo.py:missing", "must name a callable factory"),
        ("demo.py:needs_argument", "missing 1 required positional argument"),
        ("demo.py:wrong", "must return a Study"),
        ("demo.py:exits", "SystemExit"),
    ],
)
def test_invalid_factories_report_errors(tmp_path, monkeypatch, capsys, source, message):
    (tmp_path / "demo.py").write_text(
        """\
def needs_argument(value):
    pass


def wrong():
    return 42


def exits():
    raise SystemExit(0)
"""
    )
    monkeypatch.chdir(tmp_path)

    assert main(["plan", source]) == 2

    output = capsys.readouterr()
    assert output.out == ""
    assert message in output.err
    assert not (tmp_path / "work").exists()
    assert not (tmp_path / "runs").exists()


def test_new_commands_are_in_root_help(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["--help"])
    assert stopped.value.code == 0
    help_text = capsys.readouterr().out
    assert all(f"    {command} " in help_text for command in ("plan", "run", "explain", "outputs", "logs", "diff", "prune"))


def test_outputs_reports_values_and_recorded_files_after_workspace_removal(tmp_path, study_file):
    run = cli(tmp_path, "run", f"{study_file}:inspectable")
    assert run.returncode == 0, (run.stdout, run.stderr)

    borrowed = study_file.with_name("borrowed.txt")
    first = cli(tmp_path, "outputs", "evidence.1")
    assert first.returncode == 0, first.stderr
    assert "'null_value'  null" in first.stdout
    assert "'transcript'  " in first.stdout
    assert f"'borrowed'  borrowed file  accessible  {borrowed}" in first.stdout

    history = RunHistory(tmp_path / "runs")
    owned = history.outputs("evidence.1")["owned"]
    assert owned["available"] and owned["accessible"]
    address = owned["artifact"]["address"]
    assert f"'owned'  workspace file  accessible  {address}" in first.stdout
    borrowed.unlink()
    shutil.rmtree(tmp_path / "work")

    saved = history.outputs("evidence.1")["owned"]
    assert saved == {**owned, "accessible": False}
    second = cli(tmp_path, "outputs", "evidence.1")
    assert second.returncode == 0, second.stderr
    assert f"'borrowed'  borrowed file  inaccessible  {borrowed}" in second.stdout
    assert f"'owned'  workspace file  inaccessible  {address}" in second.stdout
    assert "'null_value'  null" in second.stdout
    assert "'transcript'  \"standard output" in second.stdout

    logs = cli(tmp_path, "logs", "evidence.1", "--invocation", "talk")
    assert logs.returncode == 2 and logs.stdout == ""
    assert "workspace" in logs.stderr and "missing" in logs.stderr


def test_logs_reads_only_standard_files_from_the_selected_workspace(tmp_path, study_file):
    run = cli(tmp_path, "run", f"{study_file}:inspectable")
    assert run.returncode == 0, (run.stdout, run.stderr)
    history = RunHistory(tmp_path / "runs")
    selected = history.invocation("evidence.1", "talk")
    workspace = Path(selected.workspace)
    args = ("logs", "evidence.1", "--invocation", "talk")

    logs = cli(tmp_path, *args)
    assert logs.returncode == 0, logs.stderr
    assert f"{workspace / 'stdout.log'} <==\nstandard output" in logs.stdout
    assert f"{workspace / 'stderr.log'} <==\nstandard error" in logs.stdout

    journal = AttemptJournal(tmp_path / "work", selected.record)
    with journal.claim():
        journal.append("workspace_removed", **{"try": selected.try_number, "workspace": str(workspace)})
    assert history.invocation("evidence.1", "talk").workspace_status == "reclaimed"
    assert cli(tmp_path, *args).stdout == logs.stdout

    (workspace / "stderr.log").unlink()
    partial = cli(tmp_path, *args)
    assert partial.returncode == 0
    assert "standard output" in partial.stdout
    assert f"missing {workspace / 'stderr.log'}" in partial.stderr

    (workspace / "stdout.log").unlink()
    (workspace / "stdout.log").symlink_to(study_file.with_name("borrowed.txt"))
    missing = cli(tmp_path, *args)
    assert missing.returncode == 2
    assert missing.stdout == ""
    assert f"cannot read {workspace / 'stdout.log'}" in missing.stderr
    assert f"missing {workspace / 'stderr.log'}" in missing.stderr


def test_diff_matches_full_paths_and_reports_only_saved_evidence(tmp_path, study_file):
    first = cli(tmp_path, "run", f"{study_file}:comparison")
    second = cli(tmp_path, "run", f"{study_file}:revised")
    assert first.returncode == 0, (first.stdout, first.stderr)
    assert second.returncode == 1, (second.stdout, second.stderr)

    runs_dir = tmp_path / "runs"
    history = RunHistory(runs_dir)
    key = "one%2Fscope/answer"
    before = history.invocation("comparison.1", key)
    after = history.invocation("comparison.2", key)
    assert before.record != after.record
    diff = cli(tmp_path, "diff", "comparison.1", "comparison.2", "--runs-dir", str(runs_dir))
    assert diff.returncode == 0, diff.stderr
    assert (
        f"{key}\n"
        f"  comparison.1  succeeded (claimed)  selection {before.record}#{before.try_number}\n"
        f"  comparison.2  failed (claimed)  selection {after.record}#{after.try_number}\n"
        "  Different selected attempts. Cause undetermined."
    ) in diff.stdout
    assert "new/answer\n  comparison.1  absent from Plan" in diff.stdout
    assert "  comparison.2  absent from Plan" in diff.stdout.split("old/answer\n", 1)[1]
