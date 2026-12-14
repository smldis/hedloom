"""The single-export accessor resolves the Plan's declared output."""

from pathlib import Path

import pytest

from hedloom import OutputUnavailable, Site, file, operation, returned, run_study, study


@pytest.fixture
def site(tmp_path):
    return Site(
        records_dir=str(tmp_path / "records"),
        work_dir=str(tmp_path / "work"),
        runs_dir=str(tmp_path / "runs"),
    )


@operation(outputs={"answer": returned()})
def _return_none():
    return {"answer": None}


@study(name="tests.result-value.optional-export")
def _optional_export(*, export):
    answer = _return_none.named("compute")()
    return {"answer": answer} if export else {}


def test_successful_none_is_a_value(site):
    result = run_study(_optional_export(export=True), site=site, name="result-none")

    assert result.succeeded, result.summary()
    assert "value" not in result.outputs["answer"].artifact
    assert result.value is None


def test_zero_exports_point_to_outputs(site):
    result = run_study(_optional_export(export=False), site=site, name="result-empty")

    assert result.succeeded, result.summary()
    with pytest.raises(ValueError, match=r"found 0.*result\.outputs"):
        result.value


@operation(outputs={"answer": returned()})
def _fail():
    raise RuntimeError("computation refused")


@study(name="tests.result-value.failed-export")
def _failed_export(*, include_answer):
    failed = _fail.named("fail")()
    if include_answer:
        return {"failed": failed, "answer": _return_none.named("compute")()}
    return {"failed": failed}


def test_multiple_exports_require_a_name_even_if_only_one_is_available(site):
    result = run_study(
        _failed_export(include_answer=True),
        site=site,
        name="result-multiple",
        stop_on_failure=False,
    )

    assert result.outputs["answer"].available
    assert not result.outputs["failed"].available
    with pytest.raises(ValueError, match=r"found 2.*result\.outputs"):
        result.value


def test_failed_export_points_to_its_outcome(site):
    result = run_study(
        _failed_export(include_answer=False), site=site, name="result-failed"
    )

    with pytest.raises(
        OutputUnavailable, match=r"computation refused.*result\.outputs\['failed'\]"
    ):
        result.value


@operation(outputs={"note": file("note.txt")})
def _write_note(out):
    out.note.write_text("answer")


@study(name="tests.result-value.file-export")
def _file_export():
    return {"note": _write_note.named("write")()}


def test_file_export_refuses_an_address_after_the_file_disappears(site):
    result = run_study(_file_export(), site=site, name="result-file")

    assert result.succeeded, result.summary()
    note = result.outputs["note"]
    path = Path(result.value)
    assert str(path) == note.value
    assert path.read_text() == "answer"
    path.unlink()

    assert note.available
    with pytest.raises(
        OutputUnavailable, match=r"no longer accessible.*result\.outputs\['note'\]"
    ):
        result.value
