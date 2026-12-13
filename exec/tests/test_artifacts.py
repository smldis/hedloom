"""File outputs on a shared store: record the address, never move the bytes.

The invariant: an operation's declared outputs exist after a successful run,
and a downstream invocation resolves them to the same paths.
"""

from pathlib import Path
import sys

import pytest

from hedloom_exec.artifacts import (
    MissingOutput,
    OutputDeclarationError,
    capture_outputs,
    workspace_for,
    workspace_path,
)
from hedloom_exec.attempt import ReconciliationError
from hedloom_exec.durability import Durability, execute
from hedloom_exec.identity import try_name
from hedloom_exec.lsf import LSFInteractiveTransport, SubprocessRunner
from hedloom_exec.transport import InProcessTransport

WRITES_A_FILE = [
    sys.executable,
    "-c",
    "open('sim.raw','w').write('waveform'); print('progress: done')",
]


def test_workspace_path_does_not_create_the_directory(tmp_path):
    located = workspace_path(tmp_path, "attempt")

    assert located == tmp_path / "attempt"
    assert not located.exists()


def test_workspace_path_does_not_stat_the_directory(tmp_path, monkeypatch):
    def fail(*_args, **_kwargs):
        raise AssertionError("pure resolution must not stat")

    monkeypatch.setattr(Path, "stat", fail)
    assert workspace_path(tmp_path, "attempt") == tmp_path / "attempt"


def test_workspace_for_still_creates_for_the_execution_path(tmp_path):
    located = workspace_for(tmp_path, "attempt")

    assert located.is_dir()


def test_workspace_path_and_workspace_for_agree_on_the_location(tmp_path):
    assert workspace_path(tmp_path, "attempt") == workspace_for(tmp_path, "attempt")


def farm(tmp_path, monkeypatch):
    import os

    fake = os.path.join(os.path.dirname(__file__), "fakefarm")
    monkeypatch.setenv("PATH", fake + os.pathsep + os.environ["PATH"])
    monkeypatch.setenv("FAKE_LSF_STATE", str(tmp_path / "lsf"))
    return LSFInteractiveTransport(
        defaults={"walltime": "5"}, runner=SubprocessRunner()
    )


def test_a_file_the_command_wrote_itself_is_recorded(tmp_path, monkeypatch):
    transport = farm(tmp_path, monkeypatch)
    result = execute(
        transport,
        {"command": WRITES_A_FILE, "outputs": {"raw": {"path": "sim.raw"}}},
        durability=Durability.RECORDED,
        records_dir=str(tmp_path / "attempts"),
        work_dir=str(tmp_path / "work"),


    )

    assert result.outcome == "succeeded"
    address = result.address("raw")
    assert address is not None
    assert open(address).read() == "waveform"
    assert result.artifacts["raw"]["size"] == len("waveform")


@pytest.mark.parametrize("kind", ["file", "directory"])
def test_missing_owned_output_requires_withdrawal_before_rerun(tmp_path, monkeypatch, kind):
    transport = farm(tmp_path, monkeypatch)
    command = "from pathlib import Path; Path('result')."
    command += "mkdir()" if kind == "directory" else "write_text('answer')"
    bundle = {
        "command": [sys.executable, "-c", command],
        "outputs": {"result": {"path": "result", "filesystem_kind": kind}},
    }
    options = {
        "durability": Durability.RECORDED,
        "records_dir": str(tmp_path / "records"),
        "work_dir": str(tmp_path / "work"),
    }
    first = execute(transport, bundle, **options)
    original_path = Path(first.address("result"))
    original_path.rename(tmp_path / "moved")
    events = first.journal.events()

    with pytest.raises(ReconciliationError, match="no longer accessible.*withdraw reuse"):
        execute(transport, bundle, **options)
    assert first.journal.events() == events

    with first.journal.claim():
        first.journal.withdraw_reuse(first.try_number)
    replacement = execute(transport, bundle, **options)
    assert replacement.try_number == first.try_number + 1
    assert replacement.disposition == "claimed"
    assert Path(replacement.address("result")).exists()
    assert first.journal.read_manifest(first.try_number)["outcome"] == "succeeded"


def test_uncertain_artifact_access_does_not_change_reuse(tmp_path, monkeypatch):
    transport = farm(tmp_path, monkeypatch)
    bundle = {"command": WRITES_A_FILE, "outputs": {"raw": {"path": "sim.raw"}}}
    options = {"durability": Durability.RECORDED, "records_dir": str(tmp_path / "records")}
    first = execute(transport, bundle, **options)
    events = first.journal.events()

    def refuse_access(_artifact):
        raise PermissionError("filesystem access is unavailable")

    with monkeypatch.context() as patch:
        patch.setattr("hedloom_exec.attempt.artifact_accessible", refuse_access)
        with pytest.raises(ReconciliationError, match="could not verify access"):
            execute(transport, bundle, **options)

    assert first.journal.events() == events
    repeated = execute(transport, bundle, **options)
    assert repeated.disposition == "completed"
    assert repeated.try_number == first.try_number


def test_stdout_is_diagnostics_not_the_result(tmp_path, monkeypatch):
    """A command that prints progress while writing its real answer to disk."""

    transport = farm(tmp_path, monkeypatch)
    result = execute(
        transport,
        {"command": WRITES_A_FILE, "outputs": {"raw": {"path": "sim.raw"}}},
        durability=Durability.RECORDED,
        records_dir=str(tmp_path / "attempts"),
        work_dir=str(tmp_path / "work"),


    )

    assert set(result.artifacts) == {"raw"}
    workdir = tmp_path / "work" / try_name(result.journal.identity, 0)
    assert "progress: done" in (workdir / "stdout.log").read_text()


def test_a_command_may_declare_stdout_as_its_output(tmp_path, monkeypatch):
    transport = farm(tmp_path, monkeypatch)
    result = execute(
        transport,
        {
            "command": [sys.executable, "-c", "print('42')"],
            "outputs": {"answer": {"stream": "stdout"}},
        },
        durability=Durability.RECORDED,
        records_dir=str(tmp_path / "attempts"),
        work_dir=str(tmp_path / "work"),


    )

    assert result.artifacts["answer"]["value"].strip() == "42"


def test_a_promised_output_that_never_appears_fails_the_invocation(
    tmp_path, monkeypatch
):
    transport = farm(tmp_path, monkeypatch)
    result = execute(
        transport,
        {
            "command": [sys.executable, "-c", "print('done')"],
            "outputs": {"raw": {"path": "sim.raw"}},
        },
        durability=Durability.RECORDED,
        records_dir=str(tmp_path / "attempts"),
        work_dir=str(tmp_path / "work"),


    )

    assert result.outcome == "failed"
    assert "was not produced" in result.detail["error"]


def test_each_attempt_gets_its_own_workspace(tmp_path, monkeypatch):
    """A rerun must not write over the evidence of the previous attempt."""

    transport = farm(tmp_path, monkeypatch)
    common = {
        "durability": Durability.RECORDED,
        "records_dir": str(tmp_path / "attempts"),
        "work_dir": str(tmp_path / "work"),


    }
    missing = {
        "command": [sys.executable, "-c", "pass"],
        "outputs": {"raw": {"path": "sim.raw"}},
    }
    first = execute(transport, missing, **common)
    second = execute(transport, missing, **common)

    assert first.outcome == "failed" and second.outcome == "failed"
    assert first.journal.identity == second.journal.identity
    assert len(list((tmp_path / "work").iterdir())) == 2


def test_an_unrelated_file_in_the_workspace_is_not_promoted(tmp_path, monkeypatch):
    """Only what was declared is recorded; the rest stays as unnamed evidence."""

    transport = farm(tmp_path, monkeypatch)
    result = execute(
        transport,
        {
            "command": [
                sys.executable,
                "-c",
                "open('sim.raw','w').write('x'); open('scratch.tmp','w').write('y')",
            ],
            "outputs": {"raw": {"path": "sim.raw"}},
        },
        durability=Durability.RECORDED,
        records_dir=str(tmp_path / "attempts"),
        work_dir=str(tmp_path / "work"),


    )

    assert set(result.artifacts) == {"raw"}
    workdir = tmp_path / "work" / try_name(result.journal.identity, 0)
    assert (workdir / "scratch.tmp").exists()


def test_downstream_resolves_the_recorded_address(tmp_path, monkeypatch):
    """The point of a shared store: the next step opens the same path."""

    transport = farm(tmp_path, monkeypatch)
    common = {
        "durability": Durability.RECORDED,
        "records_dir": str(tmp_path / "attempts"),
        "work_dir": str(tmp_path / "work"),

    }
    produced = execute(
        transport,
        {"command": WRITES_A_FILE, "outputs": {"raw": {"path": "sim.raw"}}},

        **common,
    )

    consumer = InProcessTransport({"measure": lambda model: open(model).read().upper()})
    measured = execute(
        consumer,
        {
            "operation": "measure",
            "inputs": {"model": produced.artifacts["raw"]["address"]},
            "resolved_inputs": {"model": produced.address("raw")},
        },

        **common,
    )

    assert measured.value == "WAVEFORM"


def test_capturing_a_different_file_is_a_different_result():
    from hedloom_exec.reuse import input_digest

    base = {"command": ["sim"], "outputs": {"raw": {"path": "a.raw"}}}
    other = {"command": ["sim"], "outputs": {"raw": {"path": "b.raw"}}}
    assert input_digest(base) != input_digest(other)


def test_file_and_directory_declarations_have_different_identities():
    from hedloom_exec.reuse import input_digest

    file_output = {"outputs": {"result": {"path": "result"}}}
    directory_output = {
        "outputs": {
            "result": {"path": "result", "filesystem_kind": "directory"}
        }
    }

    assert input_digest(file_output) != input_digest(directory_output)


def test_an_output_escaping_its_workspace_is_refused(tmp_path):
    with pytest.raises(OutputDeclarationError, match="outside its working directory"):
        capture_outputs(
            {"raw": {"path": "../elsewhere.raw"}}, workdir=tmp_path
        )


def test_an_unknown_declaration_kind_is_refused(tmp_path):
    with pytest.raises(OutputDeclarationError, match="declares none of"):
        capture_outputs({"raw": {"somehow": True}}, workdir=tmp_path)


def test_a_missing_file_is_reported_as_missing(tmp_path):
    with pytest.raises(MissingOutput):
        capture_outputs({"raw": {"path": "nope.raw"}}, workdir=tmp_path)


def test_a_directory_records_its_shape_and_recursive_payload_size(tmp_path):
    tree = tmp_path / "bundle"
    (tree / "nested").mkdir(parents=True)
    (tree / "first.dat").write_bytes(b"abc")
    (tree / "nested" / "second.dat").write_bytes(b"12345")

    (captured,) = capture_outputs(
        {"bundle": {"path": "bundle", "filesystem_kind": "directory"}},
        workdir=tmp_path,
    )

    assert captured.kind == "directory"
    assert captured.size == 8
    assert captured.modified_ns is not None


def test_a_directory_declared_as_a_file_is_rejected(tmp_path):
    (tmp_path / "result.dat").mkdir()

    with pytest.raises(MissingOutput, match="was not produced as a file"):
        capture_outputs({"result": {"path": "result.dat"}}, workdir=tmp_path)


def test_a_file_declared_as_a_directory_is_rejected(tmp_path):
    (tmp_path / "bundle").write_text("not a tree")

    with pytest.raises(MissingOutput, match="was not produced as a directory"):
        capture_outputs(
            {"bundle": {"path": "bundle", "filesystem_kind": "directory"}},
            workdir=tmp_path,
        )


def test_an_empty_declared_directory_is_a_valid_output(tmp_path):
    (tmp_path / "bundle").mkdir()

    (captured,) = capture_outputs(
        {"bundle": {"path": "bundle", "filesystem_kind": "directory"}},
        workdir=tmp_path,
    )

    assert captured.kind == "directory"
    assert captured.size == 0
