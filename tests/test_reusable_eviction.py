import json

import pytest

from hedloom import (
    OutputUnavailable,
    Reproducibility,
    Site,
    file,
    located,
    operation,
    parameter,
    returned,
    run_study,
    study,
)
from hedloom.cli import main
from hedloom.discovery import RunHistory


@operation(
    config={"source": parameter(str)},
    outputs={
        "owned": file("result.txt"),
        "borrowed": file(external=True, identity="content"),
        "count": returned(),
    },
)
def write_result(out, *, source):
    out.owned.write_text("owned result")
    return {"borrowed": located(source), "count": 12}


@study
def export_result(source):
    result = write_result.named("write")(source=source)
    return {"owned": result.owned, "borrowed": result.borrowed, "count": result.count}


def test_manual_prune_evicts_reusable_workspace_and_preserves_run_history(tmp_path, capsys):
    external = tmp_path / "external.txt"
    external.write_text("externally owned")
    external_mode = external.stat().st_mode
    profile = tmp_path / "site.toml"
    profile.write_text(
        '[study]\nrecords_dir = "records"\nwork_dir = "work"\nruns_dir = "runs"\n'
        '[retention]\nfloor = "0s"\n'
        '[[retention.rule]]\nname = "successful"\noutcome = ["succeeded"]\nkeep_logs = false\n'
    )
    site = Site.from_file(profile)
    history = RunHistory(site.runs_dir)
    subject = export_result(str(external))
    reproducibility = Reproducibility(enabled=False)

    first = run_study(subject, site=site, name="eviction", reproducibility=reproducibility)
    second = run_study(subject, site=site, name="eviction", reproducibility=reproducibility)
    original = first["write"]
    assert original.ran and second["write"].reused
    assert (second["write"].record, second["write"].try_number) == (
        original.record, original.try_number
    )
    owned = first.outputs["owned"].path
    assert owned.read_text() == "owned result"
    assert second.outputs["owned"].path == owned
    assert first.outputs["borrowed"].path == external
    saved = {run.run_id: history.outputs(run.run_id) for run in (first, second)}
    selected = {run.run_id: history.invocation(run.run_id, "write") for run in (first, second)}
    assert all(outputs["owned"]["accessible"] for outputs in saved.values())

    selector = f"{original.record}#{original.try_number}"
    capsys.readouterr()
    location = ["--site", str(profile)]
    assert main(["pin", *location, selector, "--reason", "review"]) == 0
    pin_id = capsys.readouterr().out.split()[0]
    preview = ["prune", *location, "--json"]
    prune = [*preview, "--apply"]
    assert main(preview) == 0
    protected = json.loads(capsys.readouterr().out)
    assert protected["candidates"] == []
    assert [
        (row["identity"], row["try"], row["reason"]) for row in protected["skipped"]
    ] == [(original.record, original.try_number, "pinned")]
    assert main(prune) == 0
    assert json.loads(capsys.readouterr().out)["removed"] == []
    assert owned.read_text() == "owned result"

    assert main(["unpin", *location, pin_id, "--reason", "review complete"]) == 0
    capsys.readouterr()
    assert main(prune) == 0
    reclaimed = json.loads(capsys.readouterr().out)
    assert [(row["identity"], row["try"]) for row in reclaimed["removed"]] == [
        (original.record, original.try_number)
    ]
    assert not owned.parent.exists()
    assert external.read_text() == "externally owned"
    assert external.stat().st_mode == external_mode
    assert first.outputs["owned"].available and not first.outputs["owned"].accessible
    with pytest.raises(OutputUnavailable, match="no longer accessible"):
        _ = first.outputs["owned"].path

    third = run_study(subject, site=site, name="eviction", reproducibility=reproducibility)
    replacement = third["write"]
    assert replacement.ran and replacement.record == original.record
    assert replacement.try_number > original.try_number
    assert third.outputs["owned"].path != owned
    assert third.outputs["owned"].path.read_text() == "owned result"

    for run in (first, second):
        current = history.invocation(run.run_id, "write")
        before = selected[run.run_id]
        assert (current.record, current.try_number, current.execution_id, current.disposition) == (
            before.record, before.try_number, before.execution_id, before.disposition
        )
        assert current.workspace_status == "reclaimed"
        assert current.journal_verified
        outputs = saved[run.run_id]
        outputs["owned"]["accessible"] = False
        assert history.outputs(run.run_id) == outputs
        assert outputs["owned"]["available"]
        assert outputs["borrowed"]["accessible"]
        assert outputs["count"]["value"] == 12
