"""Public delegation boundaries across planning, submission, reuse and recovery."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from hedloom import (
    RunHistory, Site, address, artifact, delegated, directory, file, input_artifact,
    local, operation, parameter, request, requests, resolve, returned, runtime, study,
    withdraw_request,
)
from hedloom.cli import main
from hedloom_exec.attempt import AttemptError, accept_for_reuse
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.planned import PlanDerivationError, prepare_invocations
from hedloom_flow.authoring import AuthoringError, BindingError
from hedloom_flow.model import ContractError
from test_delegated_walkthrough import DISABLED, completed, pending


question = delegated(name="question", outputs={"verdict": returned()})
fresh = delegated(name="question", outputs={"verdict": returned()}, execution="each_submission")


@operation(inputs={"raw": artifact("value")}, outputs={"value": returned()})
def record_answer(raw):
    return {"value": raw}


@study
def ask(*, again=False):
    answer = (fresh if again else question).named("review")().verdict
    return {"verdict": answer, "echo": record_answer.named("echo")(raw=answer).value}


@pytest.fixture
def profile(tmp_path):
    path = tmp_path / "site.toml"
    path.write_text('[study]\nrecords_dir="records"\nwork_dir="work"\nruns_dir="runs"\n')
    return Site.from_file(path), str(path)


def response(ref, value):
    return {"request_id": ref.request_id, "outputs": {"verdict": value}}


def submit(owner, *, again=False):
    return owner.submit(ask(again=again), name="ask", reproducibility=DISABLED)


def test_plan_round_trip_and_refusal(profile):
    site, _ = profile
    subject = ask()
    assert "question" not in subject.implementations
    assert "external submission" in subject.preview(site).summary()
    assert "after review" in subject.summary()
    assert not Path(site.work_dir).exists()
    data = json.loads(json.dumps(subject.document))
    assert data["schema_version"] == 5
    item, automated = prepare_invocations(data)
    assert automated.bundle["implementation"]["kind"] == "python"
    assert automated.policy["name"] == "local"
    with pytest.raises(PlanDerivationError, match="cannot use a placement"):
        prepare_invocations({**data, "invocations": [
            {**data["invocations"][0], "policy": automated.policy}, data["invocations"][1]
        ]})
    assert item.bundle["implementation"] == {"kind": "delegated"}
    assert item.policy is None
    operation = next(op for op in data["operations"] if op["identity"]["name"] == "question")
    operation["implementation"]["fingerprint"] = "exchange-v2"
    with pytest.raises(PlanDerivationError, match="unsupported delegated"):
        prepare_invocations(data)
    for invalid in [directory("tree"), file("file"), file("outputs/collision", identity="content"),
                    file("bad//path", identity="content"), file("a/./b", identity="content"),
                    file(external=True, identity="content")]:
        with pytest.raises(ContractError):
            delegated(name="invalid", outputs={"out": invalid})
    with pytest.raises(ContractError):
        delegated(name="invalid", outputs={})
    with pytest.raises(AuthoringError):
        study(lambda: question.options(policy=local())())()
    guided = delegated(name="guided", config={"why": parameter(str)}, outputs={"out": returned()})
    for call in [lambda: guided("reason"), lambda: guided(), lambda: guided(wrong="reason")]:
        with pytest.raises(BindingError):
            study(call)()


def test_shared_consumer_withdrawal_and_closed_request(profile):
    site, _ = profile
    with runtime(site) as owner:
        a, b = submit(owner), submit(owner)
        try:
            ref = pending(a, {"review"})["review"]
            assert pending(b, {"review"})["review"].request_id == ref.request_id
            assert len(request(site, ref.request_id).consumers) == 2
            history = RunHistory(site.runs_dir)
            first = history.invocation(a.run_id, "review")
            assert first.execution_id and first.execution_id == history.invocation(b.run_id, "review").execution_id
            assert first.request_id == ref.request_id
            a.stop()
            assert a.wait(10).state == "STOPPED"
            resolve(site, ref.request_id, response(ref, False))
            assert b.result(10).outputs["echo"].value is False
            assert not a.wait(10).outputs["verdict"].available
            stopped = history.invocation(a.run_id, "review")
            assert stopped.stop_cause["scope"] == "run"
            assert stopped.eligibility == "eligible" and stopped.try_outcome is None
            assert stopped.selected_execution_state == "succeeded"
            assert history.invocation(a.run_id, "echo").eligibility == "not_evaluated"
            assert history.invocation(b.run_id, "echo").try_outcome == "succeeded"
        finally:
            a.stop()
            b.stop()
        c = submit(owner, again=True)
        try:
            old = pending(c, {"review"})["review"]
            withdraw_request(site, old.request_id, actor="operator", reason="superseded")
            result = c.wait(10)
            assert result["review"].outcome == "cancelled"
            assert result["echo"].stop_cause["scope"] == "request"
            assert result["echo"].block_reason == "superseded"
            assert result["echo"].eligibility == "blocked" and result["echo"].try_outcome is None
            with pytest.raises(ValueError, match="closed"):
                resolve(site, old.request_id, response(old, True))
            (old.workspace / "response.json").write_text(json.dumps(response(old, True)))
            assert "late" in request(site, old.request_id).diagnostic
            with pytest.raises(AttemptError):
                accept_for_reuse(AttemptJournal(site.records_dir, old.record), reason="no result")
        finally:
            c.stop()


def test_json_content_controls_downstream_reuse_and_history(profile):
    site, _ = profile
    values = [{"nested": [1, False, None, "✓", 0.1], "bytes": 3, "digest": "data"},
              {"digest": "data", "bytes": 3, "nested": [1, False, None, "✓", 0.1]},
              True, False, 0, None, "null", [0, 1], [1, 0]]
    with runtime(site) as owner:
        for index, value in enumerate(values):
            run = submit(owner)
            try:
                ref = pending(run, {"review"})["review"]
                if index:
                    assert ref.record == journal.identity and ref.try_number == index
                resolve(site, ref.request_id, response(ref, value))
                result = run.result(10)
                assert result["echo"].reused == (index == 1)
                for name in ("verdict", "echo"):
                    assert result.outputs[name].available
                    assert result.outputs[name].value == value
                    saved = RunHistory(site.runs_dir).outputs(run.run_id)[name]
                    assert saved["available"] and saved["value"] == value
                replay = completed(submit(owner))
                assert replay["review"].reused and replay["echo"].reused
                assert replay["review"].request_id == ref.request_id
                assert RunHistory(site.runs_dir).invocation(replay.run_id, "review").resolution["value"] == {"verdict": value}
                journal = AttemptJournal(site.records_dir, ref.record)
                with journal.claim():
                    journal.withdraw_reuse(index)
            finally:
                run.stop()


def test_cli_and_python_submit_same_contract(profile, tmp_path, capsys):
    site, path = profile
    with runtime(site) as owner:
        run = submit(owner)
        try:
            ref = pending(run, {"review"})["review"]
        finally:
            run.stop()
            run.wait(10)
    capsys.readouterr()
    assert main(["requests", "--site", path, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["request_id"] == ref.request_id
    assert main(["requests", "show", ref.request_id, "--site", path]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "pending"
    source = tmp_path / "answer.json"
    command = ["resolve", ref.request_id, "--site", path, "--from", str(source)]
    for invalid in [b'{"request_id":1,"request_id":2}', b'{"outputs":{},"request_id":"stale"}']:
        source.write_bytes(invalid)
        assert main(command) == 2
        assert not (ref.workspace / "response.json").exists()
    source.write_text(json.dumps(response(ref, None)))
    assert main(command) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "submitted"
    assert request(site, ref.request_id).status == "submitted"
    with runtime(site) as owner:
        assert completed(submit(owner)).outputs["echo"].value is None
    assert request(site, ref.request_id).status == "resolved"


def test_recover_after_owner_process_loss(profile):
    site, path = profile
    script = """
import os, sys, time
from hedloom import Site, delegated, runtime, study, returned, Reproducibility
question = delegated(name="question", outputs={"verdict": returned()})
@study
def inquiry():
    return question.named("review")().verdict
owner = runtime(Site.from_file(sys.argv[1]))
run = owner.submit(inquiry(), name="lost", reproducibility=Reproducibility(enabled=False))
while not run.snapshot().pending_requests:
    if run.done():
        raise RuntimeError(run.wait().error)
    time.sleep(.02)
os._exit(0)
"""
    subprocess.run([sys.executable, "-c", script, path], check=True, timeout=25)
    ref, = requests(site)
    assert RunHistory(site.runs_dir).read_run("lost.1").history_status == "incomplete"
    resolve(site, ref.request_id, response(ref, "offline"))
    with runtime(site) as owner:
        result = completed(submit(owner))
        assert result["review"].request_id == ref.request_id
        assert result.outputs["echo"].value == "offline"
    assert RunHistory(site.runs_dir).read_run("lost.1").history_status == "incomplete"


def test_exact_large_source_before_selection(tmp_path):
    source = tmp_path / "data"
    with source.open("wb") as stream:
        stream.truncate(64 * 1024**2 + 1)
    times = source.stat()
    site = Site(records_dir=str(tmp_path / "records"), runs_dir=str(tmp_path / "runs"),
                work_dir=str(tmp_path / "work"), address_spaces={"files": str(tmp_path)})
    review = delegated(name="large", inputs={"original": artifact("data")}, outputs={"verdict": returned()})
    @study
    def large():
        data = input_artifact(address("files", "data"), artifact=artifact("data"))
        return review.named("review")(original=data).verdict

    with runtime(site) as owner:
        for index in range(2):
            run = owner.submit(large(), name="large", reproducibility=DISABLED)
            try:
                ref = pending(run, {"review"})["review"]
                if index:
                    assert ref.record != previous
                previous = ref.record
                resolve(site, ref.request_id, response(ref, True))
                assert run.result(15).succeeded
            finally:
                run.stop()
            with source.open("r+b") as stream:
                stream.write(b"x")
            os.utime(source, ns=(times.st_atime_ns, times.st_mtime_ns))


def test_automated_missing_body_does_not_open_a_request(profile):
    from hedloom import Study
    from hedloom_exec.planned import finalize_invocation
    from hedloom_flow import operation as unbound

    @unbound(name="question", outputs={"verdict": returned()})
    def automated():
        return {"verdict": True}

    @study
    def ordinary():
        return automated().verdict

    site, _ = profile
    auto = ordinary()
    automated_item = finalize_invocation(prepare_invocations(auto.document)[0], {})
    delegated_item = finalize_invocation(prepare_invocations(ask().document)[0], {})
    assert automated_item.input_digest != delegated_item.input_digest
    with runtime(site) as owner:
        result = owner.submit(Study(auto.plan, {}, name="no-body"), name="auto",
                              reproducibility=DISABLED).wait(10)
    assert not result.succeeded and not requests(site)
    assert "no implementation" in result.report.outcomes[0].error


def test_bad_committed_file_blocks_delivery_without_rewriting_history(profile):
    from hedloom import OutputUnavailable
    from hedloom_exec.artifacts import fingerprint_content

    external = delegated(name="report", outputs={"report": file("final", identity="content")})

    @operation(inputs={"path": artifact("file")}, outputs={"value": returned()})
    def read_report(path):
        return {"value": Path(path).read_text()}

    @study
    def check():
        report = external.named("review")().report
        return {"file": report, "value": read_report.named("read")(path=report).value}

    site, _ = profile
    with runtime(site) as owner:
        run = owner.submit(check(), name="good", reproducibility=DISABLED)
        try:
            ref = pending(run, {"review"})["review"]
            path = ref.workspace / ref.declaration["outputs"]["report"]["path"]
            path.write_bytes(b"abc")
            resolve(site, ref.request_id, {"request_id": ref.request_id, "outputs": {
                "report": {"bytes": 3, "digest": fingerprint_content(path)}}})
            good = run.result(10)
        finally:
            run.stop()
        accepted = good.outputs["file"].path
        accepted.chmod(0o600)
        accepted.write_bytes(b"bad")
        bad = owner.submit(check(), name="bad", stop_on_failure=False, reproducibility=DISABLED).wait(10)
        assert not bad.succeeded and bad["review"].outcome == "failed"
        assert bad["review"].try_outcome == "succeeded"
        assert "digest mismatch" in bad["review"].delivery_error
        assert bad["read"].outcome == "blocked" and not bad.outputs["file"].available
        with pytest.raises(OutputUnavailable):
            _ = bad.outputs["file"].value
        row = RunHistory(site.runs_dir).invocation(bad.run_id, "review")
        assert row.selected_execution_state == "succeeded" and row.delivery_error
        assert not RunHistory(site.runs_dir).outputs(bad.run_id)["file"]["available"]


def test_default_combined_store_and_cli_withdrawal_scope(tmp_path, capsys):
    profile = tmp_path / "combined.toml"
    profile.write_text('[study]\nwork_dir="workspace"\nruns_dir="runs"\n')
    site = Site.from_file(profile)
    assert site.records_dir == site.work_dir
    with runtime(site) as owner:
        run = submit(owner)
        try:
            ref = pending(run, {"review"})["review"]
            args = ["requests", "withdraw", ref.request_id, "--site", str(profile)]
            assert main(args) == 0
            assert "every consumer" in capsys.readouterr().err
            assert not run.done() and request(site, ref.request_id).status == "pending"
            assert main(args + ["--actor", "operator", "--reason", "obsolete", "--apply"]) == 0
            assert run.wait(10)["review"].stop_cause["scope"] == "request"
        finally:
            run.stop()
        replacement = submit(owner)
        try:
            new = pending(replacement, {"review"})["review"]
            assert new.record == ref.record and new.try_number == ref.try_number + 1
            assert new.request_id != ref.request_id
            resolve(site, new.request_id, response(new, None))
            delivered = replacement.result(10)
            assert delivered["review"].artifacts["verdict"]["value"] is None
            assert delivered.outputs["echo"].value is None
        finally:
            replacement.stop()
