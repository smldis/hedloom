"""Reuse evidence from the public plan command."""

from hedloom.cli import main


def test_plan_reads_the_selected_site_without_submitting(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    authored = tmp_path / "preview_plan.py"
    authored.write_text(
        """\
from pathlib import Path

from hedloom import operation, returned, study


@operation(outputs={"value": returned()})
def preview_plan_stable():
    with Path("calls").open("a") as handle:
        handle.write("stable\\n")
    return {"value": 42}


@operation(outputs={"value": returned()}, execution="each_submission")
def preview_plan_observe():
    with Path("calls").open("a") as handle:
        handle.write("fresh\\n")
    return {"value": 0}


@study
def make_study():
    return {"stable": preview_plan_stable.named("stable")(),
            "fresh": preview_plan_observe.named("fresh")()}
"""
    )
    profiles = tmp_path / "profiles"
    profiles.mkdir()
    profile = profiles / "site.toml"
    profile.write_text(
        '[study]\nrecords_dir = "records"\nwork_dir = "payloads"\nruns_dir = "history"\n'
    )
    source = f"{authored.name}:make_study"
    explicit_site = ["--site", str(profile)]

    assert main(["plan", source, *explicit_site]) == 0
    cold = capsys.readouterr().out
    assert "2 invocations" in cold
    assert "0 reusable, 1 no_evidence, 1 unresolved" in cold
    assert "record_missing" in cold and "fresh_execution" in cold
    assert list(profiles.iterdir()) == [profile]
    assert not (tmp_path / "calls").exists()

    assert main(["run", source, *explicit_site]) == 0
    capsys.readouterr()
    before = {path: path.stat().st_mtime_ns for path in tmp_path.rglob("*")}

    assert main(["plan", source, *explicit_site]) == 0
    warm = capsys.readouterr().out
    assert "1 reusable, 0 no_evidence, 1 unresolved" in warm
    assert "candidate_available" in warm and "fresh_execution" in warm

    assert main(["plan", source]) == 0
    default = capsys.readouterr().out
    assert "0 reusable, 1 no_evidence, 1 unresolved" in default
    assert before == {path: path.stat().st_mtime_ns for path in tmp_path.rglob("*")}
