"""A Study can consume an exact saved output without importing its producer Plan."""

import json
import os
import time
from dataclasses import replace
from pathlib import Path

import pytest

from hedloom import (
    Reproducibility,
    RunHistory,
    Site,
    SiteError,
    address,
    artifact,
    artifacts,
    delegated,
    file,
    flow,
    input_artifact,
    located,
    operation,
    parameter,
    resolve,
    returned,
    run_study,
    runtime,
    study,
)
from hedloom.history import HistoryError
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.planned import PlanDerivationError, plan_bundles
from hedloom_exec.prune import RetentionError, RetentionPolicy, RetentionRule, survey
from test_delegated_walkthrough import pending


SAMPLES = artifact("samples")
PRODUCER = "capture/read%2Fall"
DISABLED = Reproducibility(enabled=False)
FILE_SPACE = "hedloom-history-v1"


def site_at(root):
    return Site(records_dir=str(root / "records"), work_dir=str(root / "work"),
                runs_dir=str(root / "runs"))


def run(subject, site, name):
    return run_study(subject, site=site, name=name, reproducibility=DISABLED)


def reclaimable(site):
    policy = RetentionPolicy((RetentionRule("succeeded", outcome=("succeeded",)),), floor="0s")
    return survey(site.records_dir, policy, work_dir=site.work_dir)


@operation(config={"text": parameter(str)}, outputs={
    "samples": file("samples.txt", kind=SAMPLES, identity="content"),
    "extra": file("extra.txt", kind=SAMPLES),
    "review": returned(kind="review"),
    "path_value": returned(kind=SAMPLES),
})
def capture(out, text):
    if not text:
        raise ValueError("capture failed")
    out.samples.write_text(text.upper())
    out.extra.write_text(text.lower())
    return {"review": None, "path_value": str(out.samples)}


@flow
def capture_group(text):
    result = capture.named("read/all")(text=text)
    return {"primary": result.samples, "review": result.review}


@study
def publish(text):
    return capture_group.named("capture")(text)


@operation(inputs={"samples": SAMPLES}, outputs={"measurement": returned()})
def measure(samples):
    return {"measurement": Path(samples).read_text()}


@study
def measure_saved(selection):
    return measure.named("measure")(selection)


@operation(inputs={"samples": SAMPLES}, config={"barrier": parameter(str)},
           outputs={"measurement": returned()})
def measure_when_released(samples, barrier):
    started = Path(barrier)
    started.touch()
    deadline = time.monotonic() + 10
    while not started.with_suffix(".release").exists():
        if time.monotonic() > deadline:
            raise TimeoutError("test release did not arrive")
        time.sleep(0.01)
    return {"measurement": Path(samples).read_text()}


@study
def held_consumer(selection, barrier):
    return measure_when_released.named("measure")(selection, barrier=barrier)


@operation(inputs={"samples": artifacts("samples")}, outputs={"report": returned()})
def measure_sequence(samples):
    return {"report": [Path(path).read_text() for path in samples]}


@flow
def compare_inputs(samples):
    return measure_sequence.named("measure")(samples)


@study
def compare_saved(first, last, live_text="current"):
    site_file = input_artifact(address(FILE_SPACE, "samples.txt"), artifact=SAMPLES)
    current = capture.named("current")(text=live_text).samples
    return compare_inputs.named("compare")([first, site_file, current, last])


@operation(inputs={"review": artifact("review")}, outputs={"verdict": returned()})
def accept_review(review):
    return {"verdict": {"recorded_none": review is None}}


@study
def use_review(selection):
    return accept_review.named("accept")(selection)


review_samples = delegated(name="historical-review", inputs={"samples": SAMPLES},
                           outputs={"verdict": returned()})


@study
def review_saved(selection):
    return review_samples.named("review")(samples=selection)


@operation(config={"path": parameter(str)}, outputs={
    "verified": file(kind=SAMPLES, external=True, identity="content"),
    "declared": file(kind=SAMPLES, external=True, identity="declared"),
})
def borrow_samples(path):
    return {"verified": located(path), "declared": located(path, identity="v1")}


@study
def publish_borrowed(path):
    result = borrow_samples.named("borrow")(path=path)
    return {"verified": result.verified, "declared": result.declared}


def test_exact_selection_survives_later_runs_and_keeps_requested_and_executed_history(tmp_path):
    origin = site_at(tmp_path / "origin")
    other_origin = site_at(tmp_path / "other-origin")
    target = site_at(tmp_path / "target")
    history = RunHistory(origin.runs_dir)
    first = run(publish("A"), origin, "samples")
    alias = run(publish("A"), origin, "samples")
    newest = run(publish("B"), origin, "samples")
    equal_bytes = run(publish("a"), origin, "samples")
    other = run(publish("A"), other_origin, "samples")
    original = first[PRODUCER]
    assert alias[PRODUCER].reused and newest.outputs["primary"].path.read_text() == "B"
    assert other.run_id == first.run_id
    assert other[PRODUCER].record == original.record
    assert other[PRODUCER].try_number == original.try_number
    captured_identity = first.outputs["primary"].artifact["identity"]
    assert other.outputs["primary"].artifact["identity"] == captured_identity
    assert equal_bytes.outputs["primary"].artifact["identity"] == captured_identity
    assert equal_bytes[PRODUCER].record != original.record
    journals = {path: path.read_bytes() for path in Path(origin.records_dir).glob("*.jsonl")}

    measured = run(measure_saved(history.artifact(first.run_id, "primary")), target, "first")
    repeated = run(measure_saved(history.artifact(alias.run_id, invocation=PRODUCER, output="samples")),
                   target, "alias")
    independent = run(measure_saved(RunHistory(other_origin.runs_dir).artifact(other.run_id, "primary")),
                      target, "other-store")
    distinct = run(measure_saved(history.artifact(equal_bytes.run_id, "primary")), target, "other-record")

    results = (measured, repeated, independent, distinct)
    assert [result.value for result in results] == ["A"] * 4
    assert [result["measure"].reused for result in results] == [False, True, False, False]
    assert repeated["measure"].record == measured["measure"].record
    assert len({result["measure"].record for result in results}) == 3
    assert all(len(result.report.outcomes) == 1 for result in results)
    assert {path: path.read_bytes() for path in Path(origin.records_dir).glob("*.jsonl")} == journals

    target_history = RunHistory(target.runs_dir)
    fresh = target_history.invocation(measured.run_id, "measure")
    reused = target_history.invocation(repeated.run_id, "measure")
    requested = reused.requested_inputs["samples"]
    executed = reused.executed_inputs["samples"]
    assert requested["producer"] == executed["producer"] == {
        "records_dir": origin.records_dir,
        "record": original.record,
        "try_number": original.try_number,
        "try_started_at": original.try_started_at,
        "output": "samples",
    }
    assert requested["identity"] == executed["identity"]
    assert requested["identity"]["mode"] == "exact"
    assert requested["artifact_identity"] == executed["artifact_identity"] == captured_identity
    assert fresh.requested_inputs["samples"] == fresh.executed_inputs["samples"] == executed
    assert executed["history"] == {
        "runs_dir": origin.runs_dir,
        "run_id": first.run_id,
        "invocation_id": original.invocation_id,
        "invocation": PRODUCER,
        "export": "primary",
    }
    assert requested["history"] == {**executed["history"], "run_id": alias.run_id, "export": None}
    other_input = target_history.invocation(independent.run_id, "measure").executed_inputs["samples"]
    assert other_input["producer"]["records_dir"] == other_origin.records_dir
    assert other_input["history"]["runs_dir"] == other_origin.runs_dir


def test_flow_composes_historical_site_and_live_inputs(tmp_path):
    site = replace(site_at(tmp_path), address_spaces={FILE_SPACE: str(tmp_path)})
    path = tmp_path / "samples.txt"
    path.write_text("site-v1")
    history = RunHistory(site.runs_dir)
    saved = run(publish("ABC"), site, "samples")
    alias = run(publish("ABC"), site, "samples")
    alternate = run(publish("DEF"), site, "samples")
    extra = history.artifact(saved.run_id, invocation="read%2Fall", output="extra")
    primary = history.artifact(saved.run_id, "primary")
    same_extra = history.artifact(alias.run_id, invocation=PRODUCER, output="extra")
    new_extra = history.artifact(alternate.run_id, invocation=PRODUCER, output="extra")

    first = run(compare_saved(extra, primary), site, "comparison")
    unchanged = run(compare_saved(same_extra, primary), site, "comparison")
    path.write_text("site-v2")
    changed_site = run(compare_saved(same_extra, primary), site, "comparison")
    changed_live = run(compare_saved(same_extra, primary, live_text="later"), site, "comparison")
    changed_history = run(compare_saved(new_extra, primary, live_text="later"), site, "comparison")

    comparisons = (first, unchanged, changed_site, changed_live, changed_history)
    assert [comparison.value for comparison in comparisons] == [
        ["abc", "site-v1", "CURRENT", "ABC"],
        ["abc", "site-v1", "CURRENT", "ABC"],
        ["abc", "site-v2", "CURRENT", "ABC"],
        ["abc", "site-v2", "LATER", "ABC"],
        ["def", "site-v2", "LATER", "ABC"],
    ]
    assert [comparison["current"].reused for comparison in comparisons] == [False, True, True, False, True]
    assert all(len(comparison.report.outcomes) == 2 for comparison in comparisons)

    evidence = [history.invocation(comparison.run_id, "compare/measure") for comparison in comparisons]
    assert len({selection.invocation_id for selection in evidence}) == 1
    assert [selection.disposition for selection in evidence] == ["claimed", "reused", "claimed", "claimed", "claimed"]
    requests = [selection.requested_inputs["samples"] for selection in evidence]
    changes = [
        [position for position, (previous, current) in enumerate(zip(before, after, strict=True))
         if previous["identity"] != current["identity"]]
        for before, after in zip(requests, requests[1:])
    ]
    assert changes == [[], [1], [2], [0]]

    inputs = evidence[0].executed_inputs["samples"]
    assert [entry["representation"] for entry in inputs] == ["file"] * 4
    extra_input, site_input, live_input, primary_input = inputs
    assert extra_input["history"]["invocation"] == PRODUCER
    assert extra_input["producer"]["output"] == "extra"
    assert extra_input["producer"]["record"] == primary_input["producer"]["record"] == saved[PRODUCER].record
    assert site_input["source"]["address"] == {"address_space": FILE_SPACE, "locator": "samples.txt"}
    assert site_input["value"] == str(path)
    assert live_input["producer"]["record"] == first["current"].record
    assert primary_input["producer"]["output"] == "samples"
    assert requests[1][0]["history"]["run_id"] == alias.run_id
    assert evidence[1].executed_inputs["samples"][0]["history"]["run_id"] == saved.run_id
    assert requests[4][0]["producer"]["record"] == alternate[PRODUCER].record


def test_structured_history_source_requires_a_resolver(tmp_path):
    site = site_at(tmp_path)
    saved = run(publish("A"), site, "samples")
    selected = RunHistory(site.runs_dir).artifact(saved.run_id, "primary")
    document = measure_saved(selected).document

    with pytest.raises(SiteError, match="requires selection resolver 'history'"):
        site.resolve_sources(document)
    with pytest.raises(SiteError, match="resolver|history"):
        site.fingerprints(document)
    with pytest.raises(PlanDerivationError, match="resolv|history"):
        plan_bundles(document)


def test_reclaimed_try_does_not_redirect_to_new_standing_try(tmp_path):
    origin = site_at(tmp_path / "origin")
    target = site_at(tmp_path / "target")
    history = RunHistory(origin.runs_dir)
    first = run(publish("A"), origin, "samples")
    old = first[PRODUCER]
    selected = measure_saved(history.artifact(first.run_id, "primary"))
    assert run(selected, target, "before-prune").value == "A"
    report = reclaimable(origin)
    assert [(candidate.identity, candidate.try_number) for candidate in report.candidates] == [
        (old.record, old.try_number),
    ]
    report.apply(actor="test")
    replacement = run(publish("A"), origin, "samples")
    assert replacement[PRODUCER].record == old.record
    assert replacement[PRODUCER].try_number > old.try_number
    assert replacement.outputs["primary"].path.read_text() == "A"

    refused = run(selected, target, "after-prune")
    assert not refused.succeeded
    assert "historical workspace reclaimed" in refused.error
    assert not any(outcome.record for outcome in refused.report.outcomes)
    assert history.invocation(first.run_id, PRODUCER).workspace_status == "reclaimed"
    plan_path = Path(target.runs_dir) / refused.run_id / "plan.json"
    (source,) = json.loads(plan_path.read_text())["sources"]
    assert source["address"]["resolver"] == "history"
    assert set(source["address"]) == {"resolver", "selection"}
    selection = source["address"]["selection"]
    assert selection["artifact_identity"] == first.outputs["primary"].artifact["identity"]
    assert selection["producer"]["try_number"] == old.try_number
    assert selection["history"]["run_id"] == first.run_id
    new = run(measure_saved(history.artifact(replacement.run_id, "primary")), target, "replacement")
    assert new.value == "A" and new["measure"].ran


def test_active_consumer_guards_producer_store_at_another_site(tmp_path):
    origin = site_at(tmp_path / "origin")
    target = site_at(tmp_path / "target")
    saved = run(publish("A"), origin, "samples")
    selection = RunHistory(origin.runs_dir).artifact(saved.run_id, "primary")
    barrier = tmp_path / "started"
    report = reclaimable(origin)
    assert len(report.candidates) == 1

    with runtime(target) as live:
        consumer = live.submit(held_consumer(selection, str(barrier)), name="held", reproducibility=DISABLED)
        try:
            deadline = time.monotonic() + 10
            while not barrier.exists():
                assert not consumer.done(), consumer.snapshot()
                assert time.monotonic() < deadline, "consumer did not enter its body"
                time.sleep(0.01)
            with pytest.raises(RetentionError, match="work root is busy"):
                report.apply(actor="test")
        finally:
            barrier.with_suffix(".release").touch()
        assert consumer.wait(10).value == "A"
        assert len(report.apply(actor="test").removed) == 1


def test_borrowed_file_digest_drift_refuses_even_on_warm_reuse(tmp_path):
    path = tmp_path / "sample.txt"
    path.write_text("abc")
    site = site_at(tmp_path)
    history = RunHistory(site.runs_dir)
    saved = run(publish_borrowed(str(path)), site, "borrowed")
    with pytest.raises(HistoryError, match="without a captured content digest"):
        history.artifact(saved.run_id, "declared")
    selected = measure_saved(history.artifact(saved.run_id, "verified"))
    assert run(selected, site, "before-drift").value == "abc"
    stat = path.stat()
    path.write_text("xyz")
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert path.stat().st_size == stat.st_size
    assert path.stat().st_mtime_ns == stat.st_mtime_ns

    refused = run(selected, site, "after-drift")

    assert not refused.succeeded
    assert "historical output content changed" in refused.error
    assert not any(outcome.record for outcome in refused.report.outcomes)


def test_returned_none_is_composable_and_absent_selections_refuse(tmp_path):
    site = site_at(tmp_path)
    history = RunHistory(site.runs_dir)
    saved = run(publish("A"), site, "samples")
    assert run(use_review(history.artifact(saved.run_id, "review")), site, "review").value == {
        "recorded_none": True,
    }

    with pytest.raises(KeyError, match="unknown"):
        history.artifact(saved.run_id, "unknown")
    with pytest.raises(KeyError, match="unknown"):
        history.artifact(saved.run_id, invocation=PRODUCER, output="unknown")
    failed = run(publish(""), site, "failed")
    assert failed[PRODUCER].outcome == "failed"
    with pytest.raises(HistoryError, match="requires a completed Run and successful producer"):
        history.artifact(failed.run_id, "review")


def test_delegated_consumer_requires_the_historical_file_port(tmp_path):
    site = site_at(tmp_path)
    history = RunHistory(site.runs_dir)
    saved = run(publish("A"), site, "samples")
    materialization = history.artifact(saved.run_id, "primary")
    address_value = history.artifact(saved.run_id, invocation=PRODUCER, output="path_value")

    with runtime(site) as live:
        review = live.submit(review_saved(materialization), name="file", reproducibility=DISABLED)
        try:
            ref = pending(review, {"review"})["review"]
            declaration = json.loads((ref.workspace / "request.json").read_text())
            path = ref.workspace / declaration["inputs"]["samples"]["path"]
            assert path.resolve() == saved.outputs["primary"].path
            resolve(site, ref.request_id, {"request_id": ref.request_id, "outputs": {"verdict": True}})
            assert review.wait(10).value is True
        finally:
            review.stop()

        review = live.submit(review_saved(address_value), name="value", reproducibility=DISABLED)
        try:
            rejected = review.wait(10)
            assert not rejected.succeeded
            assert "requires a file artifact" in rejected["review"].error
            assert rejected["review"].request_id is None
        finally:
            review.stop()


def test_record_recreation_cannot_verify_old_try_generation(tmp_path):
    origin = site_at(tmp_path / "origin")
    history = RunHistory(origin.runs_dir)
    saved = run(publish("A"), origin, "samples")
    original = saved[PRODUCER]
    selection = history.artifact(saved.run_id, "review")
    journal_path = Path(history.resolve_path(saved.run_id, PRODUCER, journal=True))
    journal_path.rename(journal_path.with_suffix(".original"))
    journal = AttemptJournal(origin.records_dir, original.record)
    with journal.claim():
        recreated_try = journal.begin_try()
        journal.publish_terminal(try_number=recreated_try, outcome="succeeded", manifest={"value": 99})
    assert recreated_try == original.try_number

    with pytest.raises(HistoryError, match="cannot verify historical try generation"):
        history.artifact(saved.run_id, "review")
    refused = run(use_review(selection), site_at(tmp_path / "target"), "recreated")
    assert not refused.succeeded
    assert "cannot verify historical try generation" in refused.error
    assert not any(outcome.record for outcome in refused.report.outcomes)
