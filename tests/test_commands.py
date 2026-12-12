"""Public CLI entry points for authored studies and saved invocation evidence."""

import os
from pathlib import Path
import subprocess
import sys

import pytest

from hedloom import RunHistory
from hedloom.cli import main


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
    path = authored / "demo.py"
    path.write_text(
        """\
from pathlib import Path

from hedloom import operation, parameter, returned, study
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
    assert not (tmp_path / ".hedloom").exists()
    assert not (tmp_path / "body-ran").exists()


def test_run_and_explain_report_the_exact_reused_attempt(tmp_path, study_file):
    first = cli(tmp_path, "run", f"{study_file}:demo")
    second = cli(tmp_path, "run", f"{study_file}:demo")

    assert first.returncode == second.returncode == 0, (first.stderr, second.stderr)
    assert "demo.1  succeeded" in first.stdout
    assert "demo.2  succeeded" in second.stdout
    assert "reused" in second.stdout

    runs_dir = tmp_path / ".hedloom" / "runs"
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
    assert "Journal directory:" in explained.stdout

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
    assert not (tmp_path / ".hedloom").exists()

    history = RunHistory(profile.parent / "runs")
    selected = history.invocation("sample.1", "answer")
    assert selected.run_reported_outcome == "failed"
    assert selected.record and selected.try_number == 0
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
    assert not (tmp_path / ".hedloom").exists()


def test_new_commands_are_in_root_help(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(["--help"])
    assert stopped.value.code == 0
    help_text = capsys.readouterr().out
    assert all(f"    {command} " in help_text for command in ("plan", "run", "explain", "prune"))
