"""One authoritative terminal event for one correctable response."""
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import os
from pathlib import Path
from threading import Barrier

import pytest

from hedloom_exec import exchange
from hedloom_exec.artifacts import fingerprint_content
from hedloom_exec.attempt import launch_or_attach
from hedloom_exec.durability import Durability, execute, observe_request
from hedloom_exec.identity import attempt_identity
from hedloom_exec.journal import AttemptJournal, ConcurrentClaim, JournalError
from hedloom_exec.reuse import input_digest


ABC = "blake2b-256:bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"


def setup(tmp_path, *, mixed=True):
    source = tmp_path / "source.txt"
    source.write_bytes(b"abc")
    outputs = {"copy": {"path": "nested/copy.txt", "artifact": {"kind": "document"},
                         "identity": "content", "filesystem_kind": "file", "external": False}}
    if mixed:
        outputs["answer"] = {"value": True, "artifact": {"kind": "value"}}
    bundle = dict(operation="copy", operation_version="1", implementation={"kind": "delegated"},
                  arguments={"guide": "Copy exactly."}, inputs={"arbitrary": {"digest": ABC}},
                  resolved_inputs={"arbitrary": str(source)}, outputs=outputs,
                  input_evidence={"arbitrary": {"value": str(source), "identity": ABC}})
    log = AttemptJournal(tmp_path / "records", attempt_identity(computation_digest=input_digest(bundle)).rendered)
    return log, bundle


def launch(log, bundle):
    result = launch_or_attach(log, None, bundle, work_dir=log.root.parent / "work")
    return exchange.reference(log.identity, result.state.try_at(result.selection.try_number))


def answer(ref, value=False):
    path = ref.workspace / ref.declaration["outputs"]["copy"]["path"]
    path.write_bytes(b"abc")
    outputs = {"copy": {"digest": ABC, "bytes": 3}}
    if "answer" in ref.declaration["outputs"]:
        outputs["answer"] = value
    return {"request_id": ref.request_id, "outputs": outputs}


def publish(ref, body):
    tmp = ref.workspace / ".tmp"
    tmp.write_bytes(body if isinstance(body, bytes) else json.dumps(body).encode())
    tmp.replace(ref.workspace / "response.json")


def test_recorded_execution_can_return_a_pending_selection(tmp_path):
    log, bundle = setup(tmp_path)
    with pytest.raises(ValueError, match="ephemeral"):
        execute(None, bundle)

    def select():
        return execute(None, bundle, durability=Durability.RECORDED,
                       records_dir=log.root, work_dir=tmp_path / "work")

    pending = select()
    assert pending.outcome == "pending" and pending.disposition == "claimed"
    assert pending.selection.request_id == pending.request.request_id
    assert log.fold().current.handle is None
    attached = select()
    assert attached.disposition == "attached" and attached.request == pending.request
    publish(pending.request, answer(pending.request, False))
    for consumer in (pending, attached):
        delivered = observe_request(consumer)
        assert delivered.selection == consumer.selection
        assert delivered.outcome == "succeeded" and delivered.value == {"answer": False}
    reused = select()
    assert reused.disposition == "completed" and reused.request == delivered.request
    assert reused.value == delivered.value


@pytest.mark.parametrize("mixed", [False, True])
def test_three_bytes_and_separate_snapshot(tmp_path, mixed):
    log, bundle = setup(tmp_path, mixed=mixed)
    ref = launch(log, bundle)
    assert launch(log, bundle) == ref
    root = ref.workspace
    request = json.loads((root / "request.json").read_bytes())
    assert request == ref.declaration
    assert request["schema"] == 1 and request["config"] == bundle["arguments"]
    source = root / request["inputs"]["arbitrary"]["path"]
    assert source.is_symlink() and fingerprint_content(source) == ABC
    value = {"bytes": 3, "digest": ABC, "nested": [1, 1.2, None, "✓", False]}
    body = answer(ref, value)
    (root / "temporary").write_text(json.dumps(body))
    assert exchange.reconcile(log, ref) == ref
    publish(ref, body)
    result = exchange.reconcile(log, ref)
    assert result.status == "resolved" and result.resolution["principal"] is None
    assert result.resolution["value"] == ({"answer": value} if mixed else {})
    accepted = {a["name"]: a for a in result.resolution["artifacts"]}
    path = Path(accepted["copy"]["address"])
    assert fingerprint_content(path) == ABC
    (root / request["outputs"]["copy"]["path"]).write_text("wrong")
    publish(ref, {})
    assert "conflict" in exchange.inspect_request(log, log.fold().current).diagnostic
    (root / "response.json").unlink()
    assert path.read_bytes() == b"abc" and launch(log, bundle) == result
    assert exchange.reconcile(log, ref) == result
    assert len([e for e in log.events() if e.event == "terminal"]) == 1
    path.unlink()
    assert exchange.verify_snapshot(result)
    assert launch(log, bundle).status == "resolved" and not path.exists()


@pytest.mark.parametrize("kind", ["malformed", "duplicate", "stale", "extra", "missing", "unknown",
                                   "nonfinite", "overflow", "length", "digest", "missing_file",
                                   "symlink", "parent", "response_link", "changed", "retargeted",
                                   "missing_input", "tampered_request"])
def test_correctable_on_same_try(tmp_path, kind):
    log, bundle = setup(tmp_path)
    ref = launch(log, bundle)
    original = answer(ref, None)
    root = ref.workspace
    source = tmp_path / "source.txt"
    link = root / ref.declaration["inputs"]["arbitrary"]["path"]
    output = root / ref.declaration["outputs"]["copy"]["path"]
    body = deepcopy(original)
    if kind == "malformed":
        body = b"{"
    elif kind == "duplicate":
        body = json.dumps(body).replace('"answer": null', '"answer": 1, "answer": null').encode()
    elif kind == "stale":
        body["request_id"] += "stale"
    elif kind == "unknown":
        body["schema"] = 1
    elif kind == "extra":
        body["outputs"]["extra"] = True
    elif kind == "missing":
        del body["outputs"]["answer"]
    elif kind in {"nonfinite", "overflow"}:
        body = json.dumps(body).replace("null", "NaN" if kind == "nonfinite" else "1e999").encode()
    elif kind == "length":
        body["outputs"]["copy"]["bytes"] = True
    elif kind == "digest":
        body["outputs"]["copy"]["digest"] = "wrong"
    elif kind in {"symlink", "missing_file"}:
        output.unlink()
        if kind == "symlink":
            output.symlink_to(source)
    elif kind == "parent":
        output.parent.rename(root / "payload")
        output.parent.symlink_to(root / "payload")
    elif kind == "retargeted":
        other = tmp_path / "other"
        other.write_bytes(b"abc")
        link.unlink()
        link.symlink_to(other)
    elif kind == "missing_input":
        source.unlink()
    elif kind == "changed":
        times = source.stat()
        source.write_bytes(b"def")
        os.utime(source, ns=(times.st_atime_ns, times.st_mtime_ns))
    elif kind == "tampered_request":
        (root / "request.json").write_text("{}")
    publish(ref, body)
    if kind == "response_link":
        (root / "response.json").rename(root / "other")
        (root / "response.json").symlink_to(root / "other")
    pending = exchange.reconcile(log, ref)
    assert pending.status == "pending" and pending.diagnostic
    assert not list(root.glob(".hedloom-accepted-*"))
    if kind == "parent":
        output.parent.unlink()
        (root / "payload").rename(output.parent)
    if kind == "symlink":
        output.unlink()
    source.write_bytes(b"abc")
    link.unlink()
    link.symlink_to(source)
    (root / "request.json").write_bytes(exchange._encode(ref.declaration))
    publish(ref, answer(ref, None))
    result = exchange.reconcile(log, ref)
    assert result.status == "resolved" and result.resolution["value"] == {"answer": None}
    assert result.request_id == ref.request_id and result.try_number == 0


def test_replacement_during_capture_never_mixes_answers(tmp_path, monkeypatch):
    log, bundle = setup(tmp_path)
    ref = launch(log, bundle)
    publish(ref, answer(ref, "before"))
    capture = exchange._capture
    def race(*args):
        result = capture(*args)
        publish(ref, answer(ref, "after"))
        return result
    with monkeypatch.context() as patch:
        patch.setattr(exchange, "_capture", race)
        assert "changed" in exchange.reconcile(log, ref).diagnostic
    assert not list(ref.workspace.glob(".hedloom-accepted-*"))
    assert exchange.reconcile(log, ref).resolution["value"]["answer"] == "after"


@pytest.mark.parametrize("phase", ["reservation", "staged", "committed"])
def test_process_loss_recovers_from_journal(tmp_path, monkeypatch, phase):
    log, bundle = setup(tmp_path)
    original = AttemptJournal.publish_terminal
    def crash(*args, **kwargs):
        if phase == "committed":
            original(*args, **kwargs)
        raise SystemExit
    with monkeypatch.context() as patch:
        if phase == "reservation":
            patch.setattr(exchange, "ensure_published", crash)
            with pytest.raises(SystemExit):
                launch(log, bundle)
        else:
            ref = launch(log, bundle)
            publish(ref, answer(ref))
            patch.setattr(AttemptJournal, "publish_terminal", crash)
            with pytest.raises(SystemExit):
                exchange.reconcile(log, ref)
    log = AttemptJournal(log.root, log.identity)
    saved = log.fold().current.request["declaration"]["request_id"]
    ref = launch(log, bundle)
    assert ref.request_id == saved and ref.try_number == 0
    publish(ref, answer(ref, True))
    result = exchange.reconcile(log, ref)
    assert result.resolution["value"]["answer"] is (phase != "committed")
    assert len([e for e in log.events() if e.event == "terminal"]) == 1


def test_concurrent_observers_and_withdrawal(tmp_path):
    log, bundle = setup(tmp_path)
    ref = launch(log, bundle)
    publish(ref, answer(ref))
    barrier = Barrier(3)
    def race(index):
        journal = AttemptJournal(log.root, log.identity)
        barrier.wait(5)
        try:
            if index:
                return exchange.reconcile(journal, ref)
            return exchange.withdraw(journal, ref, actor="someone", reason="obsolete")
        except (ConcurrentClaim, ValueError):
            return None
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(race, range(3)))
    assert log.fold().outcome in {"cancelled", "succeeded"}
    assert len([e for e in log.events() if e.event == "terminal"]) == 1


def test_legacy_journal_cannot_gain_exchange_events(tmp_path):
    log, bundle = setup(tmp_path)
    with log.claim():
        pass
    header = json.loads(log.log_path.read_bytes())
    header["layout_version"] = 6
    log.log_path.write_text(json.dumps(header) + "\n")
    before = log.log_path.read_bytes()
    with pytest.raises(JournalError, match="unsupported layout 6"):
        log.fold()
    with pytest.raises(JournalError, match="unsupported layout 6"):
        launch(log, bundle)
    assert log.log_path.read_bytes() == before
