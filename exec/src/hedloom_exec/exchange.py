"""Version 1 delegated file exchange.

Only the journal can make a snapshot authoritative. A resolver can replace
a response, but cannot select a try, set a path or supply a second manifest.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from hashlib import blake2b
import json
import os
import re
from pathlib import Path
import shutil
import stat
import tempfile
from uuid import uuid4

from .artifacts import _owned_workspace_marker, capture_outputs, fingerprint_content, fingerprint_stream
from .identity import try_name
from .journal import AttemptJournal, JournalError, _fsync_directory


@dataclass(frozen=True)
class Request:
    request_id: str
    record: str
    try_number: int
    workspace: Path
    status: str
    declaration: dict
    inputs: dict
    diagnostic: str | None = None
    resolution: dict | None = None
    consumers: tuple = ()


def _encode(obj):
    return (json.dumps(obj, sort_keys=True, allow_nan=False, indent=2) + "\n").encode()


def _digest(data):
    return "blake2b-256:" + blake2b(data, digest_size=32).hexdigest()


def decode(data):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key {key!r}")
            result[key] = value
        return result

    obj = json.loads(data.decode("utf-8"), object_pairs_hook=unique)
    _encode(obj)  # Reject NaN, infinity and overflowing exponents at any depth.
    return obj


def _keys(obj, keys, label):
    if not isinstance(obj, dict) or set(obj) != set(keys):
        raise ValueError(f"{label} requires exactly {sorted(keys)}")


def validate_outputs(outputs):
    if not outputs:
        raise ValueError("delegated operation requires outputs")
    paths = set()
    for name, binding in outputs.items():
        if not isinstance(binding.get("artifact", {}).get("kind"), str):
            raise ValueError(f"invalid artifact kind for {name}")
        if binding.get("value") is True:
            _keys(binding, {"artifact", "value"}, name)
            continue
        _keys(binding, {"artifact", "path", "identity", "filesystem_kind", "external"}, name)
        if (binding["identity"] != "content" or binding["filesystem_kind"] != "file"
                or binding["external"] is not False):
            raise ValueError("delegated file outputs require content identity")
        path = binding["path"]
        parts = path.split("/")
        if (any(part in ("", ".", "..") or "\0" in part for part in parts)
                or parts[0] in {"inputs", "outputs", "request.json", "response.json",
                                "README.md", "response.template.json"}
                or parts[0].startswith(".hedloom-")
                or any(p == path or p.startswith(path + "/") or path.startswith(p + "/")
                       for p in paths)):
            raise ValueError(f"unsafe or conflicting delegated path {path!r}")
        paths.add(path)


def _publish(path, data):
    fd, temporary = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _open(root, relative):
    """Walk only regular directories and a regular leaf, without following links."""
    if any(part in {"", ".", ".."} for part in relative.split("/")):
        raise ValueError(f"unsafe exchange path {relative!r}")
    directory = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        *parents, leaf = relative.split("/")
        for name in parents:
            child = os.open(name, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            os.close(fd)
            raise ValueError(f"{relative} must be a regular file")
        return os.fdopen(fd, "rb")
    finally:
        os.close(directory)


def _read(root, name):
    with _open(root, name) as stream:
        return stream.read()


def reserve(journal, number, bundle, root):
    """Record the question and original binding before publishing its directory."""
    validate_outputs(bundle["outputs"])
    root = Path(root).absolute()
    workspace = root / try_name(journal.identity, number)
    if os.path.lexists(workspace):
        raise JournalError(f"refusing existing workspace without ownership evidence: {workspace}")
    targets = {key: str(Path(value).absolute()) for key, value in bundle["resolved_inputs"].items()}
    inputs = {key: {"path": f"inputs/{index}", "digest": bundle["inputs"][key]["digest"]}
              for index, key in enumerate(sorted(targets))}
    outputs = _ports(bundle["outputs"])
    declaration = {"schema": 1, "request_id": uuid4().hex, "record": journal.identity,
                   "try": number, "operation": bundle["operation"], "config": bundle["arguments"],
                   "inputs": inputs, "outputs": outputs}
    journal.append("delegated_request", **{
        "try": number, "declaration": declaration, "digest": _digest(_encode(declaration)),
        "inputs": bundle["input_evidence"], "targets": targets, "bindings": bundle["outputs"],
        "workspace": {"path": str(workspace), "owner": uuid4().hex},
    })
    ensure_published(journal.fold().try_at(number))


def _ports(bindings):
    outputs = {}
    for key, binding in bindings.items():
        port = {"kind": binding["artifact"]["kind"]}
        if binding.get("value"):
            port["returned"] = True
        else:
            port["path"] = "outputs/" + binding["path"]
        outputs[key] = port
    return outputs


def validate_request(evidence, record, number):
    """Refuse an unknown handoff before recovery can touch a workspace."""
    try:
        question = evidence["declaration"]
        _keys(question, ("schema", "request_id", "operation", "record", "try", "inputs",
                         "config", "outputs"), "request")
        if (type(question["schema"]) is not int or question["schema"] != 1
                or type(question["try"]) is not int or question["try"] != number
                or question["record"] != record
                or not isinstance(question["request_id"], str) or not question["request_id"]
                or not isinstance(question["operation"], str)
                or not isinstance(question["config"], dict)
                or _digest(_encode(question)) != evidence["digest"]):
            raise ValueError("unsupported or inconsistent delegated request")
        validate_outputs(evidence["bindings"])
        if _encode(question["outputs"]) != _encode(_ports(evidence["bindings"])):
            raise ValueError("output declarations differ from their bindings")
        targets = evidence["targets"]
        _keys(question["inputs"], targets, "inputs")
        _keys(evidence["inputs"], targets, "bound inputs")
        for index, name in enumerate(sorted(targets)):
            port = question["inputs"][name]
            _keys(port, ("path", "digest"), "input")
            if (not Path(targets[name]).is_absolute() or port["path"] != f"inputs/{index}"
                    or not re.fullmatch("blake2b-256:[0-9a-f]{64}", port["digest"])):
                raise ValueError("invalid delegated input binding")
        path = Path(evidence["workspace"]["path"])
        if (not path.is_absolute() or path.name != try_name(record, number)
                or not re.fullmatch("[0-9a-f]{32}", evidence["workspace"]["owner"])):
            raise ValueError("invalid delegated workspace")
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise JournalError(f"invalid delegated evidence: {error}") from error


def _verify_inputs(root, evidence):
    for name, port in evidence["declaration"]["inputs"].items():
        link = root / port["path"]
        try:
            if (link.parent.is_symlink() or os.readlink(link) != evidence["targets"][name]
                    or not link.is_file() or fingerprint_content(link) != port["digest"]):
                raise ValueError("link or contents changed")
        except (OSError, ValueError) as error:
            raise ValueError(f"input {name!r} cannot be verified: {error}") from error


def ensure_published(attempt):
    """A crash before the directory rename leaves only an unreferenced staging tree."""
    evidence = attempt.request
    question = evidence["declaration"]
    workspace = Path(evidence["workspace"]["path"])
    if os.path.lexists(workspace):
        return
    workspace.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".hedloom-setup-", dir=workspace.parent))
    try:
        (stage / (".hedloom-workspace-" + evidence["workspace"]["owner"])).touch()
        (stage / "inputs").mkdir()
        (stage / "outputs").mkdir()
        for name, port in question["inputs"].items():
            (stage / port["path"]).symlink_to(evidence["targets"][name])
        _verify_inputs(stage, evidence)
        template = {}
        for name, port in question["outputs"].items():
            if "path" in port:
                (stage / port["path"]).parent.mkdir(parents=True, exist_ok=True)
                template[name] = {"bytes": 0, "digest": ""}
            else:
                template[name] = None
        _publish(stage / "response.template.json",
                 _encode({"request_id": question["request_id"], "outputs": template}))
        _publish(stage / "README.md", (
            f"# {question['operation']}\n\nCheck the linked inputs and their digests. "
            "Never edit the targets. Write and close the declared output files. "
            "Fill response.template.json with returned values and file receipts "
            "(bytes and blake2b-256: followed by the lowercase output of b2sum -l 256). "
            "Flush and close a temporary file here and rename it to response.json. "
            "A valid submission may be accepted immediately.\n\n"
            "## Request\n\n```json\n").encode() + _encode(question) + b"```\n")
        for directory, _, _ in os.walk(stage, topdown=False):
            _fsync_directory(Path(directory))
        _publish(stage / "request.json", _encode(question))
        stage.rename(workspace)
        _fsync_directory(workspace.parent)
    finally:
        if stage.exists():
            shutil.rmtree(stage)


def reference(record, attempt):
    evidence = attempt.request
    question = evidence["declaration"]
    resolution = None
    status = "pending"
    if attempt.is_terminal:
        status = "resolved" if attempt.outcome == "succeeded" else "withdrawn"
        resolution = dict(attempt.manifest["result"], committed_at=attempt.manifest["published_at"])
    return Request(question["request_id"], record, attempt.number, Path(evidence["workspace"]["path"]),
                   status, question, evidence["inputs"], resolution=resolution)


def _check_request(ref, attempt):
    if _owned_workspace_marker(ref.workspace, attempt.request["workspace"]) is None:
        raise ValueError("missing or unverified request workspace")
    if _digest(_read(ref.workspace, "request.json")) != attempt.request["digest"]:
        raise ValueError("request.json differs from the journal")


def _response(ref, data):
    answer = decode(data)
    _keys(answer, {"request_id", "outputs"}, "response")
    if answer["request_id"] != ref.request_id:
        raise ValueError("stale or invalid request_id")
    outputs = answer["outputs"]
    _keys(outputs, ref.declaration["outputs"], "outputs")
    for name, port in ref.declaration["outputs"].items():
        if "path" in port:
            receipt = outputs[name]
            _keys(receipt, {"bytes", "digest"}, name)
            if type(receipt["bytes"]) is not int or receipt["bytes"] < 0:
                raise ValueError(f"{name} requires a nonnegative byte count")
    return outputs


def _capture(ref, evidence, data, stage):
    outputs = _response(ref, data)
    values = {}
    for name, port in ref.declaration["outputs"].items():
        if "path" not in port:
            values[name] = outputs[name]
            continue
        dest = stage / evidence["bindings"][name]["path"]
        dest.parent.mkdir(parents=True, exist_ok=True)
        with _open(ref.workspace, port["path"]) as source, dest.open("xb") as target:
            shutil.copyfileobj(source, target)
            target.flush()
            os.fchmod(target.fileno(), 0o400)
            os.fsync(target.fileno())
    artifacts = []
    for artifact in capture_outputs(evidence["bindings"], workdir=stage, value=values):
        name = artifact.name
        if artifact.kind == "value":
            identity = {"mode": "content", "artifact": evidence["bindings"][name]["artifact"],
                        "representation": "json", "value": _digest(_encode(values[name]))}
            artifact = replace(artifact, identity=identity)
        elif outputs[name] != {"bytes": artifact.size, "digest": artifact.identity["value"]}:
            raise ValueError(f"output {name!r} byte count or digest mismatch")
        captured = artifact.as_data()
        if artifact.kind == "value":
            captured["value"] = values[name]  # Explicit JSON null is a supplied value.
        artifacts.append(captured)
    _publish(stage / "response.json", data)
    (stage / "response.json").chmod(0o400)
    for directory, _, _ in os.walk(stage, topdown=False):
        _fsync_directory(Path(directory))
    _fsync_directory(stage.parent)
    return dict(request_id=ref.request_id, response_digest=_digest(data), principal=None,
                response=str(stage / "response.json"), artifacts=artifacts, value=values)


def exact(journal, ref):
    attempt = journal.snapshot()[0].try_at(ref.try_number)
    if (attempt is None or not attempt.request or journal.identity != ref.record
            or attempt.request["declaration"]["request_id"] != ref.request_id):
        raise JournalError("request is not bound to this try")
    return attempt


def reconcile(journal: AttemptJournal, ref: Request):
    """Stage outside the claim. Recheck exact membership and bytes at commit."""
    attempt = exact(journal, ref)
    ref = reference(journal.identity, attempt)
    if attempt.is_terminal:
        return ref
    stage = None
    try:
        _check_request(ref, attempt)
        try:
            data = _read(ref.workspace, "response.json")
        except FileNotFoundError:
            return ref
        stage = Path(tempfile.mkdtemp(prefix=".hedloom-accepted-", dir=ref.workspace))
        result = _capture(ref, attempt.request, data, stage)
        _verify_inputs(ref.workspace, attempt.request)
        with journal.claim(create=False):
            current = exact(journal, ref)
            if current.is_terminal:
                return reference(journal.identity, current)
            _check_request(ref, current)
            if _read(ref.workspace, "response.json") != data:
                raise ValueError("response changed during validation")
            # After an ambiguous append, only the journal can say if this
            # snapshot is live. Never clean it up on that exception path.
            stage = None
            journal.publish_terminal(try_number=ref.try_number, outcome="succeeded", manifest=result)
            return reference(journal.identity, exact(journal, ref))
    except (OSError, ValueError, RecursionError) as error:
        if stage is None and (current := exact(journal, ref)).is_terminal:
            return reference(journal.identity, current)
        return replace(ref, diagnostic=str(error))
    finally:
        if stage is not None:
            shutil.rmtree(stage, ignore_errors=True)


def withdraw(journal, ref, *, actor, reason):
    if not all(isinstance(s, str) and s.strip() for s in (actor, reason)):
        raise ValueError("withdrawal requires an actor and reason")
    with journal.claim(create=False):
        current = exact(journal, ref)
        if current.is_terminal:
            raise ValueError("request is already closed")
        journal.publish_terminal(try_number=ref.try_number, outcome="cancelled",
                                 manifest=dict(request_id=ref.request_id, actor=actor, reason=reason))
        return reference(journal.identity, exact(journal, ref))


def verify_snapshot(ref):
    """Report a delivery problem without changing an accepted outcome."""
    try:
        response = Path(ref.resolution["response"]).relative_to(ref.workspace).as_posix()
        if _digest(_read(ref.workspace, response)) != ref.resolution["response_digest"]:
            raise ValueError("accepted response digest mismatch")
        for artifact in ref.resolution["artifacts"]:
            if artifact["kind"] == "file":
                path = Path(artifact["address"])
                relative = path.relative_to(ref.workspace).as_posix()
                with _open(ref.workspace, relative) as stream:
                    digest = fingerprint_stream(stream)
                if digest != artifact["identity"]["value"]:
                    raise ValueError(f"accepted output {artifact['name']} digest mismatch")
    except (OSError, ValueError) as error:
        return f"cannot deliver accepted result: {error}"
    return None


def inspect_request(journal, attempt):
    """Inspect current evidence without committing or rewriting any files."""
    ref = reference(journal.identity, attempt)
    try:
        if not attempt.is_terminal:
            _check_request(ref, attempt)
            _verify_inputs(ref.workspace, attempt.request)
        elif ref.status == "resolved":
            error = verify_snapshot(ref)
            if error:
                raise ValueError(error)
        try:
            data = _read(ref.workspace, "response.json")
        except FileNotFoundError:
            return ref
        if attempt.is_terminal:
            if ref.status == "withdrawn":
                raise ValueError("late response to withdrawn request")
            if _digest(data) != ref.resolution["response_digest"]:
                raise ValueError("response conflicts with committed snapshot")
            return ref
        outputs = _response(ref, data)
        for name, port in ref.declaration["outputs"].items():
            if "path" in port:
                with _open(ref.workspace, port["path"]) as stream:
                    digest = fingerprint_stream(stream)
                    if outputs[name] != {"bytes": stream.tell(), "digest": digest}:
                        raise ValueError(f"output {name!r} byte count or digest mismatch")
        return replace(ref, status="submitted")
    except (ValueError, RecursionError, OSError) as error:
        return replace(ref, diagnostic=str(error))


def submit(journal, ref, answer):
    """Publish exactly the resolver response, without accepting it."""
    from .artifacts import canonical_identity
    data = _encode(canonical_identity(answer))
    with journal.claim(create=False):
        attempt = exact(journal, ref)
        ref = reference(journal.identity, attempt)
        if attempt.is_terminal:
            if ref.status == "resolved" and _digest(data) == ref.resolution["response_digest"]:
                return ref
            raise ValueError("request already closed")
        _check_request(ref, attempt)
        _response(ref, data)
        _publish(ref.workspace / "response.json", data)
    return inspect_request(journal, exact(journal, ref))
