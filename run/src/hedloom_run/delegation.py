"""Short, offloaded entry and observation steps for delegated work."""
from dataclasses import dataclass

from hedloom_exec.attempt import Selection, launch_or_attach
from hedloom_exec.exchange import Request, reconcile, reference, verify_snapshot
from hedloom_exec.identity import attempt_identity
from hedloom_exec.planned import PlannedInvocation
from hedloom_exec.journal import AttemptJournal
from hedloom_run.graph import _Step, _outcome


@dataclass
class Wait:
    item: PlannedInvocation
    ref: Request
    selection: Selection
    started: str
    errors: tuple

    def step(self, *, stop=None, delivery_error=None):
        ref = self.ref
        result = ref.resolution or {}
        disposition = self.selection.disposition
        if disposition == "completed":
            disposition = "reused"
        if ref.status == "withdrawn" and not stop:
            stop = {"scope": "request", "reason": result["reason"], "request_id": ref.request_id}
        return _Step(_outcome(
            self.item, disposition="withdrawn" if stop else disposition,
            outcome="cancelled" if stop else "succeeded",
            record=ref.record, try_number=ref.try_number, request_id=ref.request_id,
            selection=self.selection, try_started_at=self.started, executed_inputs=ref.inputs,
            observation_errors=self.errors, stop_cause=stop, block_reason=stop and stop["reason"],
            delivery_error=delivery_error, error=delivery_error,
            value=None if stop else result.get("value"),
            artifacts={} if stop or delivery_error else {a["name"]: a for a in result["artifacts"]},
        ))


def select(item, config, handle):
    record = attempt_identity(computation_digest=item.input_digest).rendered
    journal = AttemptJournal(config.records_dir, record)
    result = launch_or_attach(journal, None, item.bundle, work_dir=config.work_dir,
                              publish_selection=handle.publish_selection)
    attempt = result.state.try_at(result.selection.try_number)
    return Wait(item, reference(record, attempt), result.selection, attempt.started_at,
                result.publication_errors)


def observe(records_dir, ref):
    current = reconcile(AttemptJournal(records_dir, ref.record), ref)
    error = verify_snapshot(current) if current.status == "resolved" else None
    return current, error
