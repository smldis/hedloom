
from runtime_helpers import run_study
import inspect
import importlib
from pathlib import Path

import pytest

from hedloom import RunHistory, Site, file, operation, parameter, returned, study
from hedloom.study import _apply_automatic_retention
from hedloom_run.driver import RunReport

study_module = importlib.import_module("hedloom.study")


def _site(tmp_path):
    return Site(
        records_dir=str(tmp_path / "records"), work_dir=str(tmp_path / "work"),
        retention={
            "floor": "0s",
            "rule": [
                {"name": "failures", "outcome": ["failed"]},
                {"name": "successes", "outcome": ["succeeded"]},
            ],
            "automatic": {"after_run": ["failures"]},
        },
        runs_dir=str(tmp_path / "records") + "-history",
    )


def test_a_run_applies_only_the_rules_the_site_names(tmp_path, monkeypatch):
    captured = {}

    class Found:
        def apply(self, **options):
            captured["options"] = options

    def fake_survey(root, policy, *, work_dir, exclude):
        captured["root"] = root
        captured["work_dir"] = work_dir
        captured["rules"] = tuple(rule.name for rule in policy.rules)
        assert not exclude
        return Found()

    monkeypatch.setattr(study_module, "survey", fake_survey)
    _apply_automatic_retention(_site(tmp_path), RunReport(()))
    assert captured["rules"] == ("failures",)
    assert captured["options"] == {"actor": "automatic-after-run"}


def test_automatic_apply_refuses_a_mutated_positive_revision_policy(tmp_path, monkeypatch):
    site = _site(tmp_path)
    site.retention["keep_latest"] = 1
    monkeypatch.setattr(
        study_module, "survey",
        lambda *args, **kwargs: pytest.fail("survey should not run"),
    )
    with pytest.warns(RuntimeWarning, match="positive keep_latest"):
        _apply_automatic_retention(site, RunReport(()))


def test_a_completed_run_reaches_the_post_run_trigger(tmp_path, monkeypatch):
    called = []

    @operation(outputs={"answer": returned()})
    def answer():
        return {'answer': 42}

    @study
    def subject():
        return answer()

    site = _site(tmp_path)
    monkeypatch.setattr(
        importlib.import_module("hedloom.runtime"), "_apply_automatic_retention",
        lambda selected, report: called.append((selected, report))
    )
    run = run_study(subject(), site=site, name="test-run")
    assert run.succeeded
    assert called == [(site, run.report)]


def test_no_automatic_rules_means_no_post_run_pass(tmp_path, monkeypatch):
    site = Site(records_dir=str(tmp_path / "records"),
                work_dir=str(tmp_path / "work"), runs_dir=str(tmp_path / "records") + "-history")
    monkeypatch.setattr(
        study_module, "survey",
        lambda *args, **kwargs: pytest.fail("survey should not run"),
    )
    _apply_automatic_retention(site, RunReport(()))


def test_a_prune_failure_warns_and_does_not_fail_the_run(tmp_path, monkeypatch):
    monkeypatch.setattr(
        study_module, "survey",
        lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("disk busy")),
    )
    with pytest.warns(RuntimeWarning, match="disk busy"):
        assert _apply_automatic_retention(_site(tmp_path), RunReport(())) is None


def test_automatic_prune_protects_claimed_and_reused_outputs_of_the_current_run(tmp_path):
    @operation(config={"label": parameter(str)}, outputs={"payload": file("payload.txt")})
    def write(out, *, label):
        out.payload.write_text(label)

    @study
    def subject(label):
        return write.named("write")(label=label)

    site = Site(
        work_dir=str(tmp_path / "work"), runs_dir=str(tmp_path / "runs"),
        retention={
            "floor": "0s",
            "rule": [{"name": "successes", "outcome": ["succeeded"], "keep_logs": False}],
            "automatic": {"after_run": ["successes"]},
        },
    )
    old = run_study(subject("old"), site=site, name="old")
    old_path = Path(old.value)
    assert old_path.read_text() == "old"
    reused = run_study(subject("old"), site=site, name="reused")
    assert reused["write"].reused
    assert old_path.read_text() == "old"

    new = run_study(subject("new"), site=site, name="new")
    assert Path(new.value).read_text() == "new"
    assert not old_path.exists()
    history = RunHistory(site.runs_dir)
    assert history.invocation(old.run_id, "write").workspace_status == "reclaimed"
    assert history.outputs(old.run_id)["output"]["value"] == str(old_path)
    assert not history.outputs(old.run_id)["output"]["accessible"]


def test_submit_has_no_prune_argument():
    from hedloom import Runtime
    assert "prune" not in inspect.signature(Runtime.submit).parameters
