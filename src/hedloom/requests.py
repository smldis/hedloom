"""Site-scoped access to journal-backed delegated requests."""
from dataclasses import replace
from pathlib import Path

from hedloom.discovery import RunHistory
from hedloom_exec.exchange import inspect_request, submit, withdraw
from hedloom_exec.journal import AttemptJournal


def requests(site):
    """Return all requests, including those without a live consumer."""
    return _find(site)


def _find(site, request_id=None):
    consumers = {}
    if site.runs_dir:
        for run in RunHistory(site.runs_dir).list_runs():
            for row in run.invocations:
                if row.request_id:
                    consumers.setdefault(row.request_id, []).append(dict(
                        run_id=run.run_id, address=row.address, execution_id=row.execution_id,
                        outcome=row.run_reported_outcome))
    result = []
    if Path(site.records_dir).is_dir():
        for journal in AttemptJournal.discover(site.records_dir):
            for attempt in journal.snapshot()[0].tries:
                if attempt.request and (request_id is None or
                        attempt.request["declaration"]["request_id"] == request_id):
                    ref = inspect_request(journal, attempt)
                    result.append(replace(ref, consumers=tuple(consumers.get(ref.request_id, ()))))
    return tuple(result)


def request(site, request_id):
    """Identify one request by its complete ID at this Site."""
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("an exact request ID is required")
    matches = _find(site, request_id)
    if len(matches) != 1:
        raise ValueError(f"unknown or ambiguous request {request_id!r}")
    return matches[0]


def resolve(site, request_id, answer):
    """Publish a complete response. Only a journal commit confirms resolution."""
    ref = request(site, request_id)
    return submit(AttemptJournal(site.records_dir, ref.record), ref, answer)


def withdraw_request(site, request_id, *, actor, reason):
    """Cancel this request for every consumer at the Site."""
    ref = request(site, request_id)
    return withdraw(AttemptJournal(site.records_dir, ref.record), ref, actor=actor, reason=reason)
