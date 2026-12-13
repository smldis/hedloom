"""Read-only reuse preview through the public Study API."""

from dataclasses import replace
from pathlib import Path
import sys

from hedloom import (
    InvocationPreview, Reproducibility, Site, StudyPreview, address, artifact, file,
    input_artifact, located, lsf, operation, parameter, returned, run_study, shell, stdout, study,
)
from hedloom_exec.attempt import accept_for_reuse
from hedloom_exec.journal import AttemptJournal

DISABLED = Reproducibility(enabled=False)


@operation(config={"value": parameter(int)}, outputs={"value": returned()})
def seed(*, value):
    if value < 0:
        raise ValueError("negative seed")
    return {"value": value}


@operation(inputs={"seed": artifact("value")}, outputs={"value": returned()})
def double(seed):
    return {"value": seed * 2}


@operation(config={"value": parameter(str)}, outputs={"data": file("value.txt", kind="preview")})
def write_value(out, *, value):
    out.data.write_text(value)


@operation(outputs={"value": stdout()})
def preview_stream():
    return shell(sys.executable, "-c", "print(42)")


@operation(outputs={"data": file("dynamic.txt", kind="preview", identity="content")})
def write_dynamic(out):
    out.data.write_text("runtime identity")


@operation(inputs={"data": artifact("preview")}, outputs={"value": returned()})
def read_value(data):
    return {"value": Path(data).read_text()}


@operation(outputs={"value": returned()}, execution="each_submission")
def observe_fresh():
    return {"value": 4}


@operation(config={"location": parameter(str)}, outputs={
    "data": file(kind="preview", identity="declared", external=True),
})
def borrow_value(*, location):
    return {"data": located(location, identity="example")}


@study
def static_subject(value=3):
    return double.named("double")(seed.named("seed")(value=value))


@study
def written_subject():
    return write_value.named("write")(value="letters")


@study
def stream_subject():
    return preview_stream.named("stream")()


@study
def mixed_subject():
    static_subject_value = double.named("double")(seed.named("seed")(value=3))
    changing = read_value.named("read")(write_dynamic.named("write")())
    fresh = double.named("fresh-consumer")(observe_fresh.named("fresh")())
    return {"static": static_subject_value, "changing": changing, "fresh": fresh}


@study
def source_subject():
    source = input_artifact(address("project", "given.txt"), artifact=artifact("preview"))
    return read_value.named("read")(source)


@study
def borrowed_subject(location):
    return borrow_value.named("borrow")(location=location)


@study(default_policy=lsf())
def farm_subject():
    return seed.named("seed")(value=3)


def rows(subject, site=None):
    return {item.address: item for item in subject.preview(site).invocations}


def test_default_preview_has_no_storage_side_effects(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    preview = static_subject().preview()

    assert isinstance(preview, StudyPreview)
    assert all(isinstance(item, InvocationPreview) for item in preview.invocations)
    assert tuple(item.address for item in preview.invocations) == ("seed", "double")
    assert all(item.status == "no_evidence" and item.reason == "record_missing" for item in preview.invocations)
    assert all(item.record and item.input_digest and item.try_number is None for item in preview.invocations)
    assert "no_evidence" in preview.summary()
    assert not list(tmp_path.iterdir())


def test_preview_matches_actual_reuse_for_a_static_dependency_chain(tmp_path):
    site = Site.local(tmp_path)
    subject = static_subject()
    result = run_study(subject, site=site, reproducibility=DISABLED)
    assert result.succeeded
    before = {path: path.stat().st_mtime_ns for path in tmp_path.rglob("*")}

    found = rows(subject, site)

    assert before == {path: path.stat().st_mtime_ns for path in tmp_path.rglob("*")}
    for address, item in found.items():
        outcome = result[address]
        assert item.status == "reusable" and item.reason == "candidate_available"
        assert (item.record, item.try_number) == (outcome.record, outcome.try_number)
        assert item.input_digest == outcome.input_digest
    assert {item.reason for item in rows(static_subject(99), site).values()} == {"record_missing"}


def test_runtime_inputs_leave_static_branches_independently_previewable(tmp_path):
    site = Site.local(tmp_path)
    subject = mixed_subject()
    result = run_study(subject, site=site, reproducibility=DISABLED)
    assert result.succeeded

    found = rows(subject, site)

    assert {address for address, item in found.items() if item.status == "reusable"} == {
        "seed", "double", "write"
    }
    assert found["fresh"].reason == "fresh_execution"
    for address in ("read", "fresh-consumer"):
        assert found[address].status == "unresolved"
        assert found[address].reason == "upstream_identity_required"
        assert found[address].record is None


def test_preview_does_not_resolve_declared_sources(tmp_path, monkeypatch):
    site = replace(Site.local(tmp_path / "store"), address_spaces={"project": str(tmp_path)})
    (tmp_path / "given.txt").write_text("source value")
    result = run_study(source_subject(), site=site, reproducibility=DISABLED)
    assert result.succeeded

    def unexpected_resolve(*args, **kwargs):
        raise AssertionError("preview tried to resolve an external source")

    monkeypatch.setattr(Site, "resolve", unexpected_resolve)
    read = rows(source_subject(), site)["read"]

    assert read.status == "unresolved"
    assert read.reason == "source_identity_required"
    assert read.record is None


def test_preview_never_checks_the_borrowed_output_path(tmp_path, monkeypatch):
    borrowed = tmp_path / "borrowed.txt"
    borrowed.write_text("outside the storage roots")
    site = Site.local(tmp_path / "store")
    subject = borrowed_subject(str(borrowed))
    result = run_study(subject, site=site, reproducibility=DISABLED)
    assert result.succeeded

    def unexpected_access(artifact):
        raise AssertionError("preview tried to inspect the borrowed path")

    monkeypatch.setattr("hedloom.preview.artifact_accessible", unexpected_access)
    item = rows(subject, site)["borrow"]

    assert item.status == "unresolved"
    assert item.reason == "opaque_path"
    assert (item.record, item.try_number) == (result["borrow"].record, result["borrow"].try_number)


def test_recorded_stream_output_is_reusable_without_a_path(tmp_path):
    site = Site.local(tmp_path)
    subject = stream_subject()
    result = run_study(subject, site=site, reproducibility=DISABLED)

    assert result.succeeded
    assert rows(subject, site)["stream"].status == "reusable"


def test_missing_workspace_output_does_not_appear_reusable(tmp_path):
    site = Site.local(tmp_path)
    subject = written_subject()
    result = run_study(subject, site=site, reproducibility=DISABLED)
    assert result.succeeded
    assert rows(subject, site)["write"].status == "reusable"
    result.outputs["output"].path.unlink()

    item = rows(subject, site)["write"]

    assert item.status == "unresolved"
    assert item.reason == "artifact_unavailable"
    assert item.try_number == result["write"].try_number


def test_symlinked_journal_is_refused_without_reading_it(tmp_path, monkeypatch):
    site = Site.local(tmp_path / "store")
    subject = static_subject()
    result = run_study(subject, site=site, reproducibility=DISABLED)
    outcome = result["seed"]
    log = AttemptJournal(site.records_dir, outcome.record).log_path
    external = tmp_path / "external.jsonl"
    log.rename(external)
    log.symlink_to(external)
    snapshot = AttemptJournal.snapshot

    def guarded_snapshot(journal):
        assert journal.log_path != log
        return snapshot(journal)

    monkeypatch.setattr(AttemptJournal, "snapshot", guarded_snapshot)

    item = rows(subject, site)["seed"]
    assert item.status == "unresolved"
    assert item.reason == "opaque_path"


def test_incomplete_journal_is_unresolved_and_unchanged(tmp_path):
    site = Site.local(tmp_path)
    subject = written_subject()
    result = run_study(subject, site=site, reproducibility=DISABLED)
    log = AttemptJournal(site.records_dir, result["write"].record).log_path
    with log.open("ab") as stream:
        stream.write(b'{"seq":')
    original = log.read_bytes()

    item = rows(subject, site)["write"]

    assert (item.status, item.reason) == ("unresolved", "record_unverified")
    assert log.read_bytes() == original


def test_preview_observes_failed_candidate_acceptance_and_withdrawal(tmp_path):
    site = Site.local(tmp_path)
    subject = static_subject(-1)
    result = run_study(subject, site=site, reproducibility=DISABLED)
    outcome = result["seed"]
    assert outcome.outcome == "failed"
    journal = AttemptJournal(site.records_dir, outcome.record)

    initial = rows(subject, site)["seed"]
    assert (initial.status, initial.reason) == ("no_evidence", "candidate_missing")

    accept_for_reuse(journal, reason="Keep the inspected negative result")
    accepted = rows(subject, site)["seed"]
    assert (accepted.status, accepted.try_number) == ("reusable", outcome.try_number)
    assert "recorded failed outcome" in accepted.detail

    with journal.claim():
        journal.withdraw_reuse(outcome.try_number)
    withdrawn = rows(subject, site)["seed"]
    assert (withdrawn.status, withdrawn.reason) == ("no_evidence", "candidate_missing")


def test_preview_refuses_unavailable_placement(tmp_path):
    site = Site.local(tmp_path)
    item = rows(farm_subject(), site)["seed"]

    assert item.placement == "lsf"
    assert (item.status, item.reason) == ("unresolved", "placement_unavailable")
    assert not list(tmp_path.iterdir())
