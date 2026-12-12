"""Inspection uses the outcomes and named outputs of completed runs."""

from pathlib import Path

import pytest

from hedloom import (
    OutputUnavailable,
    Site,
    artifact,
    directory,
    file,
    operation,
    returned,
    run_study,
    study,
)


@operation(outputs={
    "note": file("note.txt"),
    "pages": directory("pages"),
    "text": returned(),
})
def _write_outputs(out):
    out.note.write_text("answer")
    out.pages.mkdir()
    (out.pages / "page.txt").write_text("contents")
    return {"text": str(out.note)}


@operation(outputs={"number": returned(kind="inspection-number")})
def _fail():
    raise RuntimeError("inspection test failure")


@operation(inputs={"number": artifact("inspection-number")}, outputs={"number": returned()})
def _use_number(number):
    return {"number": number}


@study(name="tests.inspection.mixed")
def _mixed():
    _write_outputs.named("write")()
    number = _fail.named("fail")()
    return {"blocked": _use_number.named("blocked")(number), "failed": number}


@study(name="tests.inspection.artifacts")
def _artifacts():
    written = _write_outputs.named("write")()
    return {"note": written.note, "pages": written.pages, "text": written.text}


def test_inspection_reports_actual_failure_block_and_reuse(tmp_path):
    site = Site.local(tmp_path)
    first = run_study(_mixed(), site=site, stop_on_failure=False)
    second = run_study(_mixed(), site=site, stop_on_failure=False)

    assert first.reused == ()
    assert second.reused == (second["write"],)
    assert second.reused[0] is second["write"]
    assert second.failures == (second["fail"],)
    assert second.failures[0] is second["fail"]
    assert second["blocked"].outcome == "blocked"
    assert second["write"].record == first["write"].record
    assert second["write"].try_number == first["write"].try_number

    reused = second.explain("write")
    assert "succeeded (reused)" in reused
    assert second["write"].record in reused
    assert f"try {second['write'].try_number}" in reused
    assert "succeeded (claimed)" in first.explain("write")

    failed = second.explain("fail")
    assert "failed (claimed)" in failed
    assert "inspection test failure" in failed
    assert second["fail"].error in failed
    blocked = second.explain("blocked")
    assert "blocked (skipped)" in blocked
    assert second["blocked"].block_reason in blocked
    assert "No attempt selection was reported." in blocked
    with pytest.raises(OutputUnavailable, match="inspection test failure"):
        second.outputs["failed"].path
    with pytest.raises(KeyError, match="no invocation"):
        second.explain("unknown")


def test_named_paths_require_accessible_files_or_directories(tmp_path):
    result = run_study(_artifacts(), site=Site.local(tmp_path))

    assert result.succeeded, result.summary()
    assert result.failures == ()
    note = result.outputs["note"]
    pages = result.outputs["pages"]
    path = note.path
    assert isinstance(path, Path)
    assert path.is_absolute()
    assert str(path) == note.value
    assert path.read_text() == "answer"
    assert (pages.path / "page.txt").read_text() == "contents"
    text = result.outputs["text"]
    assert text.value == str(path)
    with pytest.raises(TypeError, match=r"use \.value"):
        text.path

    path.unlink()
    assert note.available
    assert not note.accessible
    assert note.value == str(path)
    with pytest.raises(OutputUnavailable, match="no longer accessible"):
        note.path
