"""Bind a previously observed output without submitting its producer.

The Plan remembers the observation. Execution identity follows the exact
store, record, try generation and output, even across different observers.
"""
from dataclasses import dataclass
import json
from pathlib import Path

from hedloom.addresses import display_address, resolve_invocation
from hedloom.history import HistoryError, selection_documents
from hedloom_exec.artifacts import verify_materialization
from hedloom_exec.identity import attempt_identity
from hedloom_exec.journal import AttemptJournal, JournalError
from hedloom_exec.planned import source_references
from hedloom_exec.prune import acquire_consumer
from hedloom_flow import ArtifactInput, address, artifact
from hedloom_run.binding import output_value


_SPACE = "hedloom-history-v1"


@dataclass(frozen=True)
class _Selection:
    source: ArtifactInput
    history: dict
    producer: dict
    captured: dict
    workspace: dict | None

    def bind(self):
        verify_materialization(self.captured, self.workspace)
        port = self.producer["output"]
        return {
            "identity": {"mode": "exact", "producer": self.producer, "kind": self.source.artifact.kind},
            "producer": self.producer,
            "history": self.history,
            "artifact_identity": self.captured["identity"],
            "representation": self.captured["kind"],
            "value": output_value({port: self.captured}, None, port),
        }


def _port(saved, export, invocation, output):
    if export is not None and invocation is None and output is None:
        exports = {item["name"]: item["reference"] for item in saved.plan["outputs"]}
        ref = exports[export]
        identifier, output = ref["invocation_id"], ref["output_name"]
    elif export is None and invocation is not None and output is not None:
        identifier = resolve_invocation(saved.addresses, invocation)
    else:
        raise ValueError("specify either an export or both invocation and output")
    operation = next((row["operation"] for row in saved.plan["invocations"] if row["id"] == identifier), None)
    definition = next((op for op in saved.plan["operations"] if op["identity"] == operation), None)
    if definition is None:
        raise HistoryError(f"unknown historical producer for {identifier}")
    ports = {port["name"]: port["artifact"]["kind"] for port in definition["outputs"]}
    return identifier, output, ports[output], operation["name"]


def select_artifact(root, saved, export, invocation, output):
    """Cross-check a saved selection with its own terminal journal manifest."""
    identifier, port, kind, operation = _port(saved, export, invocation, output)
    outcome = saved.outcomes.get(identifier, {})
    if saved.final is None or outcome.get("outcome") != "succeeded":
        raise HistoryError(f"historical output {identifier}.{port} requires a completed Run and successful producer")
    history = dict(runs_dir=str(root), run_id=saved.header["run_id"], export=export,
                   invocation_id=identifier, invocation=display_address(saved.addresses[identifier]))
    producer = dict(records_dir=saved.header["records_dir"], record=outcome["record"],
                    try_number=outcome["try_number"], try_started_at=outcome.get("try_started_at"),
                    output=port)
    record, number = producer["record"], producer["try_number"]
    if (type(number) is not int or number < 0 or not producer["try_started_at"]
            or outcome.get("operation") != operation
            or attempt_identity(computation_digest=outcome["input_digest"]).rendered != record):
        raise HistoryError("invalid historical producer reference")
    selection, binding, link = selection_documents(root / history["run_id"], identifier)
    if (outcome.get("reference_provenance") != "live-selection" or not selection
            or link.get("execution_id") != outcome["execution"].get("execution_id")
            or any((row.get("record"), row.get("try_number")) != (record, number)
                   for row in (selection, binding) if row)):
        raise HistoryError(f"missing or conflicting historical selection for {identifier}")
    captured, workspace = _verified_output(producer, outcome)
    locator = json.dumps(
        {"history": history, "producer": producer, "artifact_identity": captured["identity"]},
        sort_keys=True, separators=(",", ":"),
    )
    source = ArtifactInput(address(_SPACE, locator), artifact(kind))
    return _Selection(source, history, producer, captured, workspace)


def _verified_output(producer, outcome):
    record, number, port = producer["record"], producer["try_number"], producer["output"]
    journal = AttemptJournal(producer["records_dir"], record)
    try:
        state, diagnostics = journal.snapshot()
    except (OSError, JournalError) as error:
        raise HistoryError(f"cannot verify historical journal {journal.log_path}: {error}") from error
    selected = state.try_at(number)
    if (diagnostics or selected is None or selected.started_at != producer["try_started_at"]
            or selected.outcome != "succeeded" or not selected.manifest):
        raise HistoryError(f"cannot verify historical try generation {record}#{number}")
    captured = outcome.get("artifacts", {}).get(port)
    matches = [item for item in selected.manifest["result"].get("artifacts", []) if item["name"] == port]
    if not captured or "identity" not in captured or matches != [captured]:
        raise HistoryError(f"historical artifact does not match manifest for {record}#{number}.{port}")
    captured = matches[0]
    identity = captured["identity"]
    if captured.get("ownership") == "borrowed" and (
        not isinstance(identity, dict) or identity.get("mode") != "content"
    ):
        raise HistoryError(f"cannot verify borrowed output {port!r} without a captured content digest")
    workspace = None
    if captured.get("ownership") == "workspace":
        if selected.workspace_removed or selected.workspace_removal_pending:
            raise HistoryError(f"historical workspace reclaimed or pending removal for {record}#{number}")
        workspace = next((e.data["workspace"] for e in reversed(state.events)
                          if e.event in ("submit_intent", "delegated_request") and e.data["try"] == number), None)
    return captured, workspace


def bind_sources(site, document, guards):
    """Resolve ordinary Site sources and exact historical sources before dispatch."""
    from hedloom.discovery import RunHistory

    files, historical = [], []
    for source in document.get("sources", []):
        target = historical if source["address"]["address_space"] == _SPACE else files
        target.append(source)
    ordinary = {**document, "sources": files} if historical else document
    fingerprints = site.fingerprints(ordinary)
    bindings = site.source_addresses(ordinary, fingerprints)
    saved_runs = {}
    guarded = set()
    for key, source in source_references({"sources": historical}).items():
        locator = source["address"]["locator"]
        selection = json.loads(locator)
        observation = selection["history"]
        root, run_id = Path(observation["runs_dir"]), observation["run_id"]
        if (root, run_id) not in saved_runs:
            saved_runs[root, run_id] = RunHistory(root)._saved_run(run_id)
        saved = saved_runs[root, run_id]
        # Prune takes an exclusive lock on the producer's records root even
        # when its workspace lives elsewhere. Hold our shared lock until the
        # consumer settles, including across Sites and preparation failures.
        records = Path(saved.header["records_dir"])
        if records not in guarded:
            if not records.is_dir():
                raise HistoryError(f"historical records unavailable: {records}")
            guards.enter_context(acquire_consumer(records))
            guarded.add(records)
        export = observation["export"]
        invocation = observation["invocation_id"] if export is None else None
        port = selection["producer"]["output"] if export is None else None
        selected = select_artifact(root, saved, export, invocation, port)
        if (selected.source.address.locator != locator
                or selected.source.artifact.kind != source["artifact"]["kind"]):
            raise HistoryError(f"historical selection changed for {run_id} at {observation['invocation']}")
        bindings[key] = selected.bind()
    return fingerprints, bindings
