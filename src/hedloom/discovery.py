"""Read-only inspection of consumer history and exact computation evidence."""
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
import os

from hedloom.addresses import display_address, invocation_addresses, resolve_invocation
from hedloom.history import HistoryError, parse_run_id, read_events, read_json, read_plan, selection_documents, validate_name
from hedloom.historical import select_artifact
from hedloom_flow import ArtifactInput
from hedloom_exec.journal import AttemptJournal, JournalError
from hedloom_exec.identity import try_name
from hedloom_exec.artifacts import workspace_path, artifact_accessible
from hedloom_run.binding import output_value


@dataclass(frozen=True, slots=True)
class InvocationSnapshot:
    invocation_id: str
    address: str
    components: tuple[str, ...]
    operation: str
    run_reported_outcome: str
    selected_execution_state: str | None
    record: str | None
    try_number: int | None
    workspace: str | None
    workspace_status: str
    journal_path: str | None
    error: str | None
    blockers: tuple[str, ...] = ()
    diagnostics: tuple[str, ...] = ()
    block_reason: str | None = None
    execution_id: str | None = None
    requested_inputs: dict = field(default_factory=dict)
    executed_inputs: dict = field(default_factory=dict)
    disposition: str | None = None
    journal_verified: bool = False
    request_id: str | None = None
    resolution: dict | None = None
    stop_cause: dict | None = None
    delivery_error: str | None = None
    eligibility: str | None = None
    try_outcome: str | None = None


@dataclass(frozen=True, slots=True)
class RunSnapshot:
    run_id: str
    name: str
    occurrence: int
    study_name: str
    at: str
    last_observation: str
    history_status: str
    run_reported_outcome: str
    invocations: tuple[InvocationSnapshot, ...]
    diagnostics: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _SavedRun:
    header: dict
    plan: dict
    addresses: dict
    outcomes: dict
    final: dict | None
    last_observation: str
    diagnostics: tuple[str, ...]


def since_time(value):
    if value is None:
        return None
    if len(value) == 10:
        return datetime.strptime(value, '%Y-%m-%d').replace(tzinfo=timezone.utc)
    result = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if result.tzinfo is None:
        raise ValueError('--since timestamps require an explicit timezone')
    return result


def _removal_status(attempt):
    if attempt.workspace_removed:
        return 'reclaimed'
    if attempt.workspace_removal_pending is not None:
        return 'removal-pending'
    return None


def _workspace_status(location, removal=None):
    if location is None:
        return 'no-workspace'
    if removal is not None:
        return removal
    try:
        if not Path(location).is_dir():
            return 'missing'
        if os.access(location, os.R_OK | os.X_OK):
            return 'available'
    except OSError:
        pass
    return 'inaccessible'


class RunHistory:
    def __init__(self, runs_dir):
        if runs_dir is None:
            raise HistoryError('site declares no runs_dir')
        self.root = Path(runs_dir).resolve()
        if (self.root / 'runs').exists() or (self.root / 'allocations').exists():
            raise HistoryError(f'{self.root} has the previous saved-run layout; migrate saved data manually before reading here')

    def reproducibility(self, run_id):
        """Read the selected submission's preparation evidence."""
        parse_run_id(run_id)
        directory = self.root / run_id
        header = read_json(directory / 'run.json')
        if 'records_dir' not in header or 'work_dir' not in header:
            raise HistoryError(f'incompatible run location metadata: {directory / "run.json"}')
        key = 'reproducibility'
        reference = header.get(key)
        if reference is None:
            return None
        if reference != key + '.json':
            raise HistoryError('invalid reproducibility reference')
        if not (directory / reference).exists():
            events, _ = read_events(directory / 'events.jsonl')
            if any(row['event'] == 'run_prepared' for row in events):
                raise HistoryError('prepared run is missing its reproducibility evidence')
            terminal = next((row['data'] for row in reversed(events)
                             if row['event'] == 'run_finished'), None)
            return {'status': 'unavailable' if terminal else 'pending',
                    'reason': 'submission ended before preparation evidence was published' if terminal
                              else 'preparation evidence has not been published'}
        return read_json(directory / reference)

    def _saved_run(self, run_id):
        name, occurrence = parse_run_id(run_id)
        directory = self.root / run_id
        header = read_json(directory / 'run.json')
        if 'records_dir' not in header or 'work_dir' not in header:
            raise HistoryError(f'incompatible run location metadata: {directory / "run.json"}')
        if (header.get('name'), header.get('occurrence'), header.get('run_id')) != (name, occurrence, run_id):
            raise HistoryError(f'run header address mismatch: {run_id}')
        document = read_plan(directory / 'plan.json')
        addresses = read_json(directory / 'addresses.json')['addresses']
        if {key: tuple(parts) for key, parts in addresses.items()} != invocation_addresses(document):
            raise HistoryError('address table does not match the saved Plan')
        events, diagnostics = read_events(directory / 'events.jsonl')
        diagnostics = list(diagnostics)
        persistence_path = directory / 'persistence.json'
        if persistence_path.exists():
            persistence = read_json(persistence_path)
            diagnostics.extend(persistence['errors'])
        outcomes = {}
        final = None
        last = header['at']
        for row in events:
            last = max(last, row['at'])
            data = row['data']
            if row['event'] == 'invocation_outcome':
                identifier = data['invocation_id']
                if identifier not in addresses or identifier in outcomes and outcomes[identifier] != data:
                    raise HistoryError('unknown or conflicting invocation outcome')
                outcomes[identifier] = data
                diagnostics.extend(data.get('observation_errors', []))
            elif row['event'] == 'run_finished':
                if final is not None and final != data:
                    raise HistoryError('conflicting final events')
                final = data
                diagnostics.extend(data.get('errors', []))
            elif row['event'] == 'submission_exception':
                diagnostics.extend(data.get('errors', []))
        if final is not None and set(outcomes) != set(addresses):
            raise HistoryError('run_finished lacks complete invocation accounting')
        return _SavedRun(header, document, addresses, outcomes, final, last,
                         tuple(dict.fromkeys(diagnostics)))

    def read_run(self, run_id):
        saved = self._saved_run(run_id)
        name, occurrence = saved.header['name'], saved.header['occurrence']
        header, document, addresses = saved.header, saved.plan, saved.addresses
        outcomes, final, last = saved.outcomes, saved.final, saved.last_observation
        directory = self.root / run_id
        rows = []
        for invocation in document['invocations']:
            identifier = invocation['id']
            outcome = outcomes.get(identifier, {})
            reference = (outcome.get('record'), outcome.get('try_number'))
            execution = outcome.get('execution')
            settled = execution is not None
            if settled:
                workspace_known = 'workspace' in execution
                workspace = execution.get('workspace')
                requested_inputs = execution.get('requested_inputs', {})
            else:
                selection, binding, execution = selection_documents(directory, identifier)
                for evidence in (selection, binding):
                    if evidence and evidence.get('invocation_id') != identifier:
                        raise HistoryError('selection invocation mismatch')
                    last = max(last, evidence.get('at', last))
                if selection:
                    selected_reference = (selection.get('record'), selection.get('try_number'))
                    if selected_reference[0] is None:
                        raise HistoryError('selection without an actual reference')
                    if reference[0] is not None and reference != selected_reference:
                        raise HistoryError('live and final references conflict')
                    reference = selected_reference
                if binding and (binding.get('record'), binding.get('try_number')) != reference:
                    raise HistoryError('workspace binding reference conflict')
                workspace_known, workspace = bool(binding), binding.get('workspace')
                requested_inputs = execution.get('inputs', {})
            record, number = reference
            if (record is None) != (number is None) or (number is not None and (type(number) is not int or number < 0)):
                raise HistoryError('invalid selected reference')
            try_started_at = outcome.get('try_started_at')
            state_name = outcome.get('try_outcome')
            workspace_status = (_workspace_status(workspace) if workspace_known
                                else 'binding-unreported' if record else 'no-selection')
            journal_path = None
            issues = []
            executed_inputs = outcome.get('executed_inputs', {})
            journal_verified = False
            request_id = outcome.get("request_id") if settled else binding.get("request_id")
            resolution = None
            if record:
                if not isinstance(record, str) or Path(record).name != record or record in ('.', '..'):
                    raise HistoryError('invalid selected record')
                journal = AttemptJournal(header['records_dir'], record)
                journal_path = str(journal.log_path)
                try:
                    state, partial = journal.snapshot()
                    issues.extend(partial)
                    selected = state.try_at(number)
                    if selected is None:
                        issues.append('selected try unavailable in journal snapshot')
                    elif settled and selected.started_at != try_started_at:
                        issues.append('recorded journal does not contain the selected try generation')
                    else:
                        journal_verified = not partial
                        if not settled:
                            state_name = selected.outcome or selected.phase
                            executed_inputs = next((event.data.get('inputs', {}) for event in state.events
                                if event.event == 'inputs_bound' and event.data.get('try') == number), {})
                        if selected.request:
                            from hedloom_exec.exchange import reference as request_reference
                            request = request_reference(record, selected)
                            if request_id and request_id != request.request_id:
                                raise HistoryError('request identity mismatch')
                            request_id = request.request_id
                            resolution = request.resolution
                            state_name = selected.outcome or selected.phase
                            executed_inputs = request.inputs
                            for name, target in selected.request["targets"].items():
                                if not Path(target).is_file():
                                    issues.append(f"input {name!r} missing at {target}")
                        if not workspace_known and not settled and outcome.get('reference_provenance') == 'late-outcome':
                            if selected.handle is not None and 'workdir' in selected.handle:
                                workspace = selected.handle['workdir']
                                workspace_known = True
                        if workspace_known:
                            workspace_status = _workspace_status(workspace, _removal_status(selected))
                except (JournalError, OSError, KeyError, TypeError, ValueError, RecursionError) as error:
                    issues.append(f'cannot inspect recorded journal {journal_path}: {error}')
            blockers = tuple(edge['source']['invocation_id'] for edge in document.get('edges', [])
                             if edge.get('target_invocation_id') == identifier and edge.get('source', {}).get('invocation_id') in outcomes
                             and outcomes[edge['source']['invocation_id']]['outcome'] != 'succeeded')
            rows.append(InvocationSnapshot(identifier, display_address(addresses[identifier]),
                tuple(addresses[identifier]), invocation['operation']['name'],
                outcome.get('outcome', 'unreported'), state_name, record, number,
                workspace, workspace_status, journal_path, outcome.get('error'), blockers, tuple(issues),
                outcome.get('block_reason'), execution.get('execution_id'),
                requested_inputs, executed_inputs, disposition=outcome.get('disposition'),
                journal_verified=journal_verified, request_id=request_id, resolution=resolution,
                stop_cause=outcome.get("stop_cause"), delivery_error=outcome.get("delivery_error"), eligibility=outcome.get("eligibility"),
                try_outcome=outcome.get("try_outcome")))
        status = 'incomplete' if final is None else final['history_status']
        if saved.diagnostics and status == 'complete':
            status = 'degraded'
        return RunSnapshot(run_id, name, occurrence, header['study_name'], header['at'], last,
            status, 'unreported' if final is None else final.get('state', 'SUCCEEDED' if final['succeeded'] else 'FAILED').lower(),
            tuple(sorted(rows, key=lambda row: row.address)), saved.diagnostics)

    def list_runs(self, *, name=None, study=None, since=None):
        if name is not None:
            validate_name(name)
        cutoff = since_time(since)
        rows = []
        for path in self.root.glob('*/run.json'):
            try:
                parse_run_id(path.parent.name)
            except HistoryError:
                continue
            header = read_json(path)
            if name is not None and header['name'] != name or study is not None and header['study_name'] != study:
                continue
            if cutoff and datetime.fromisoformat(header['at']) < cutoff:
                continue
            rows.append(self.read_run(path.parent.name))
        return tuple(sorted(rows, key=lambda row: (row.at, row.run_id), reverse=True))

    def preparations(self):
        return tuple(sorted(str(path) for path in (self.root / '_meta' / 'allocations').glob('*/*')
                     if path.is_dir() and not (self.root / f'{path.parent.name}.{path.name}' / 'run.json').exists()))

    def list_invocations(self, run_id):
        return self.read_run(run_id).invocations

    def invocation(self, run_id, invocation):
        rows = self.list_invocations(run_id)
        identifier = resolve_invocation({row.invocation_id: row.components for row in rows}, invocation)
        return next(row for row in rows if row.invocation_id == identifier)

    def resolve_path(self, run_id, invocation, *, workspace=False, journal=False):
        if workspace == journal:
            raise ValueError('choose exactly one of workspace or journal')
        row = self.invocation(run_id, invocation)
        if not row.record:
            raise HistoryError('invocation has no selected execution')
        if workspace:
            if row.workspace_status != 'available':
                raise HistoryError(f'workspace: {row.workspace_status}')
            if not row.journal_verified:
                raise HistoryError('workspace: selected journal is unavailable or unverified')
            path = row.workspace
        else:
            path = row.journal_path
            if (not row.journal_verified or path is None or Path(path).is_symlink()
                    or not Path(path).is_file() or not os.access(path, os.R_OK)):
                raise HistoryError(f'journal missing or inaccessible: {path}')
        return str(Path(path).resolve())

    def artifact(self, run_id: str, export: str | None = None, *,
                 invocation: str | None = None, output: str | None = None) -> ArtifactInput:
        """Select an exact saved producer port for use in another Study.

        Name either a Run export or an invocation and its output port. The
        returned declaration can be passed directly to scalar or collection
        inputs. Runtime verifies the original selection again before reuse.
        """
        saved = self._saved_run(run_id)
        return select_artifact(self.root, saved, export, invocation, output).source

    def outputs(self, run_id):
        """Resolve named exports from the invocation results saved with the run."""
        saved = self._saved_run(run_id)
        result = {}
        for output in saved.plan.get('outputs', []):
            reference = output['reference']
            evidence = saved.outcomes.get(reference.get('invocation_id'), {})
            name = reference.get('output_name')
            artifacts = evidence.get('artifacts', {})
            available = evidence.get('outcome') == 'succeeded' and name in artifacts
            artifact = artifacts[name] if available else None
            value = output_value(artifacts, evidence['value'], name) if available else None
            try:
                accessible = available and artifact_accessible(artifact)
            except OSError:
                accessible = False
            result[output['name']] = {'available': available, 'value': value,
                'artifact': artifact, 'accessible': accessible}
        return result


def list_attempts(records_dir, *, work_dir=None, since=None, outcome=None, record=None, try_number=None):
    cutoff = since_time(since)
    rows = []
    if record and (Path(record).name != record or record in ('.', '..')):
        raise ValueError('record must be one identity')
    if record:
        journal = AttemptJournal(records_dir, record)
        journals = (journal,) if journal.exists() else ()
    else:
        journals = AttemptJournal.discover(records_dir) if Path(records_dir).is_dir() else ()
    for journal in journals:
        state, diagnostics = journal.snapshot()
        created = next((event for event in state.events if event.event == 'created'), None)
        for item in state.tries:
            if try_number is not None and item.number != try_number or outcome is not None and item.outcome != outcome:
                continue
            times = [event.at for event in state.events if event.data.get('try') == item.number]
            if cutoff and (not times or datetime.fromisoformat(times[0]) < cutoff):
                continue
            workspace = Path(item.workspace) if item.workspace else None
            if workspace is None and "workdir" not in (item.handle or {}):
                workspace = workspace_path(work_dir or records_dir, try_name(journal.identity, item.number))
            rows.append(dict(record=journal.identity, try_number=item.number,
                operation=created.data.get('operation') if created else None,
                at=times[0] if times else None, last_observation=times[-1] if times else None,
                state=item.outcome or item.phase, standing=state.reuse_try == item.number,
                pins=[pin.pin_id for pin in state.pins if pin.is_active and pin.try_number == item.number],
                workspace=str(workspace.resolve()) if workspace is not None else None,
                payload=('no-workspace' if workspace is None else
                         _removal_status(item) or ('available' if workspace.is_dir() else 'absent')),
                diagnostics=list(diagnostics)))
    return tuple(sorted(rows, key=lambda row: row['at'] or '', reverse=True))
