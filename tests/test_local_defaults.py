"""Local one-shot execution through the public façade."""

from pathlib import Path

import pytest

from hedloom import RunHistory, Site, lsf, operation, returned, run_study, study
from hedloom.history import HistoryError
from hedloom_exec.journal import AttemptJournal


@operation(outputs={"value": returned()})
def local_value():
    return {"value": 7}


@study(name="local-defaults")
def local_subject():
    return local_value.named("work")()


@study(name="local defaults with spaces")
def fallback_subject():
    return local_value.named("work")()


@study(name="farm-defaults", default_policy=lsf())
def farm_subject():
    return local_value.named("work")()


@pytest.mark.parametrize("root", [None, Path("custom")])
def test_local_site_anchors_paths_without_creating_directories(tmp_path, monkeypatch, root):
    monkeypatch.chdir(tmp_path)
    site = Site.local() if root is None else Site.local(root)
    base = tmp_path / (root or ".")
    monkeypatch.chdir(tmp_path.parent)

    assert Path(site.records_dir) == base / "work"
    assert Path(site.work_dir) == base / "work"
    assert Path(site.runs_dir) == base / "runs"
    assert set(site.placements) == {"local"}
    assert not (base / "work").exists()
    assert not (base / "runs").exists()


def test_one_shot_defaults_save_results_and_reuse_across_runs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    first = run_study(local_subject())
    second = run_study(local_subject())

    assert first.succeeded and second.succeeded
    assert first.outputs["output"].value == second.outputs["output"].value == 7
    assert (first.run_id, second.run_id) == ("local-defaults.1", "local-defaults.2")
    assert not first["work"].reused and second["work"].reused
    assert (first["work"].record, first["work"].try_number) == (
        second["work"].record, second["work"].try_number
    )

    work = tmp_path / "work"
    journal = AttemptJournal(work, first["work"].record)
    assert journal.log_path == work / f'{first["work"].record}.jsonl'
    assert journal.log_path.is_file()
    history = RunHistory(tmp_path / "runs")
    assert history.read_run(second.run_id).run_reported_outcome == "succeeded"
    assert history.resolve_path(second.run_id, "work", journal=True) == str(journal.log_path)
    assert Path(history.resolve_path(second.run_id, "work", workspace=True)).parent == work


def test_invalid_declared_submission_name_falls_back(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    result = run_study(fallback_subject())

    assert result.succeeded
    assert result.study_name == "local defaults with spaces"
    assert result.run_id == "study.1"


def test_invalid_explicit_name_is_refused(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    with pytest.raises(HistoryError, match="submission name"):
        run_study(local_subject(), name="invalid/name")

    assert not (tmp_path / "work").exists()
    assert not (tmp_path / "runs").exists()


def test_explicit_site_is_used_with_the_default_name(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    site = Site(
        records_dir=str(tmp_path / "custom-records"),
        work_dir=str(tmp_path / "custom-work"),
        runs_dir=str(tmp_path / "custom-runs"),
        placements={"local": 2},
    )

    result = run_study(local_subject(), site=site)

    assert result.succeeded
    assert result.run_id == "local-defaults.1"
    assert Path(result.history.location) == tmp_path / "custom-runs" / result.run_id
    assert Path(site.records_dir).is_dir()
    assert Path(site.work_dir).is_dir()
    assert not (tmp_path / "work").exists()
    assert not (tmp_path / "runs").exists()


@pytest.mark.parametrize("configured_from_file", [False, True])
def test_work_dir_is_the_record_root(tmp_path, monkeypatch, configured_from_file):
    profile_directory = tmp_path / "profile"
    profile_directory.mkdir()
    if configured_from_file:
        profile = profile_directory / "site.toml"
        profile.write_text('[study]\nwork_dir = "shared"\nruns_dir = "saved"\n')
        monkeypatch.chdir(tmp_path)
        site = Site.from_file(profile)
    else:
        monkeypatch.chdir(profile_directory)
        site = Site(work_dir="shared", runs_dir="saved")
    assert Path(site.records_dir) == Path(site.work_dir) == profile_directory / "shared"
    assert Path(site.runs_dir) == profile_directory / "saved"


def test_default_site_refuses_unavailable_farm_placement(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    result = run_study(farm_subject())

    assert result.state == "FAILED"
    assert result["work"].record is None
    assert "asks for placement 'lsf'" in result["work"].error
