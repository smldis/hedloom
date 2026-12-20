"""Durable consumer history, including the invocation results delivered to a run."""
from contextlib import ExitStack, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path
import fcntl
import json
import os
import re
import tempfile
import uuid
import warnings

from hedloom.addresses import invocation_addresses

SCHEMA = 4
_REVISION_GATE_LOCKS = ContextVar('revision_gate_locks', default=None)


class HistoryError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class RunReference:
    run_id: str
    location: str


@dataclass(frozen=True, slots=True)
class HistoryPersistence:
    location: str
    status: str
    errors: tuple[str, ...] = ()


def now():
    return datetime.now(timezone.utc).isoformat()


def validate_name(name):
    if not isinstance(name, str) or re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]*', name) is None:
        raise HistoryError('submission name must match [A-Za-z0-9][A-Za-z0-9._-]*')
    return name


def parse_run_id(value):
    name, dot, suffix = value.rpartition('.')
    validate_name(name)
    if not dot or re.fullmatch(r'[1-9][0-9]*', suffix) is None:
        raise HistoryError('a complete run address requires a positive canonical occurrence, e.g. experiment.1')
    return name, int(suffix)


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def mkdir(path):
    path = Path(path)
    if path.is_dir():
        return
    mkdir(path.parent)
    try:
        path.mkdir()
    except FileExistsError:
        if not path.is_dir():
            raise
    fsync_dir(path.parent)


def read_json(path):
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError) as error:
        raise HistoryError(f'cannot read {path}: {error}') from error
    if not isinstance(data, dict) or type(data.get('schema_version')) is not int or data.get('schema_version') not in (SCHEMA, 5):
        raise HistoryError(f'incompatible or malformed history document: {path}')
    return data


def read_plan(path):
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError) as error:
        raise HistoryError(f'cannot read saved Plan {path}: {error}') from error
    if not isinstance(data, dict) or data.get('schema_version') != 4:
        raise HistoryError(f'incompatible saved Plan: {path}')
    return data


def publish(path, data, *, immutable=False, exact=False):
    path = Path(path)
    document = data if exact else {'schema_version': SCHEMA, **data}
    encoded = (json.dumps(document, sort_keys=True) + '\n').encode()
    fd, temporary = tempfile.mkstemp(prefix='.publish-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        if immutable:
            try:
                os.link(temporary, path)
            except FileExistsError:
                old = read_json(path)
                new = json.loads(encoded)
                old.pop('at', None)
                new.pop('at', None)
                if old != new:
                    raise HistoryError(f'conflicting immutable history reference at {path}')
        else:
            os.replace(temporary, path)
        fsync_dir(path.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


@contextmanager
def _history_lock(path, *, write):
    gate = _REVISION_GATE_LOCKS.get()
    if gate is not None and path in gate:
        if write:
            raise HistoryError(f'cannot write {path} within a revision maintenance gate')
        yield gate[path]
        return

    with path.open('a+b' if write else 'rb') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX if write else fcntl.LOCK_SH)
        yield stream


def _acceptance_row(raw, path):
    try:
        row = json.loads(raw)
        sequence, run_id, status = row['sequence'], row['run_id'], row['status']
        if type(sequence) is not int or sequence < 1:
            raise ValueError('invalid acceptance sequence')
        parse_run_id(run_id)
        if status not in ('reserved', 'published'):
            raise ValueError('invalid acceptance status')
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise HistoryError(f'invalid acceptance entry in {path}: {error}') from error
    return sequence, run_id, status


def _last_acceptance_sequence(stream):
    end = stream.seek(0, os.SEEK_END)
    start = end
    tail = b''
    while start and tail.count(b'\n') < 2:
        size = min(start, 4096)
        start -= size
        stream.seek(start)
        tail = stream.read(size) + tail
    lines = tail.rsplit(b'\n', 2)
    if lines[-1]:
        # Only a newline-terminated append can have been acknowledged.
        stream.truncate(end - len(lines[-1]))
        os.fsync(stream.fileno())
    if len(lines) == 1:
        return 0
    return _acceptance_row(lines[-2], stream.name)[0]


def _append_acceptance(stream, sequence, run_id, status):
    entry = dict(sequence=sequence, run_id=run_id, status=status)
    stream.seek(0, os.SEEK_END)
    stream.write((json.dumps(entry, sort_keys=True) + '\n').encode())
    stream.flush()
    os.fsync(stream.fileno())


def _publish_run_header(root, location, header):
    ledger = root / '_meta' / 'accepted.jsonl'
    with _history_lock(ledger, write=True) as stream:
        sequence = _last_acceptance_sequence(stream) + 1
        if sequence == 1 and any(root.glob('*/run.json')):
            raise HistoryError(f'acceptance history is missing for existing runs in {root}')
        _append_acceptance(stream, sequence, header['run_id'], 'reserved')
        fsync_dir(ledger.parent)
        publish(location / 'run.json', {**header, 'acceptance_sequence': sequence}, immutable=True)
        _append_acceptance(stream, sequence, header['run_id'], 'published')


def read_accepted_runs(runs_dir):
    """Return verified (acceptance sequence, run ID) pairs in domain order."""
    root = Path(runs_dir).resolve()
    ledger = root / '_meta' / 'accepted.jsonl'
    reservations = {}
    seen = set()
    published = set()
    try:
        with _history_lock(ledger, write=False) as stream:
            stream.seek(0)
            for raw in stream:
                if not raw.endswith(b'\n'):
                    raise HistoryError(f'incomplete acceptance entry in {ledger}')
                sequence, run_id, status = _acceptance_row(raw, ledger)
                if status == 'reserved':
                    if sequence != len(reservations) + 1 or run_id in seen:
                        raise HistoryError(f'conflicting acceptance reservation in {ledger}')
                    reservations[sequence] = run_id
                    seen.add(run_id)
                else:
                    if sequence != len(reservations) or reservations.get(sequence) != run_id or sequence in published:
                        raise HistoryError(f'conflicting acceptance publication in {ledger}')
                    published.add(sequence)

            if any(path.parent.name not in seen for path in root.glob('*/run.json')):
                raise HistoryError(f'saved run has no acceptance reservation in {ledger}')

            accepted = []
            for sequence, run_id in reservations.items():
                header_path = root / run_id / 'run.json'
                if sequence not in published and not header_path.exists():
                    continue
                header = read_json(header_path)
                recorded = header.get('acceptance_sequence')
                if header.get('run_id') != run_id or type(recorded) is not int or recorded != sequence:
                    raise HistoryError(f'acceptance sequence or run identity mismatch: {header_path}')
                accepted.append((sequence, run_id))
            return tuple(accepted)
    except OSError as error:
        raise HistoryError(f'cannot verify run acceptance in {ledger}: {error}') from error


def _history_membership(runs_dir, work_dir):
    return {'runs_dir': str(Path(runs_dir).resolve()),
            'work_dir': None if work_dir is None else str(Path(work_dir).resolve())}


def _read_history_domain(path):
    domain = read_json(path)
    members = domain.get('members')
    if type(domain.get('complete')) is not bool or not isinstance(members, list):
        raise HistoryError(f'invalid history domain: {path}')
    for member in members:
        if (not isinstance(member, dict) or set(member) != {'runs_dir', 'work_dir'}
                or not isinstance(member['runs_dir'], str) or not Path(member['runs_dir']).is_absolute()
                or (member['work_dir'] is not None
                    and (not isinstance(member['work_dir'], str) or not Path(member['work_dir']).is_absolute()))):
            raise HistoryError(f'invalid history domain membership: {path}')
    return domain


def _register_history_domain(records_dir, runs_dir, work_dir):
    records = Path(records_dir).resolve()
    directory = records / '.run-history'
    path = directory / 'domain.json'
    mkdir(directory)
    with _history_lock(directory / 'lock', write=True):
        if path.exists():
            domain = _read_history_domain(path)
        else:
            domain = {'complete': not any(entry != directory for entry in records.iterdir()), 'members': []}
        member = _history_membership(runs_dir, work_dir)
        if member not in domain['members']:
            domain['members'].append(member)
            publish(path, domain)


def validate_history_domain(records_dir, runs_dir, work_dir):
    """Require one known run/work membership before deriving retention coverage."""
    directory = Path(records_dir).resolve() / '.run-history'
    path = directory / 'domain.json'
    try:
        with _history_lock(directory / 'lock', write=False):
            domain = _read_history_domain(path)
            if not domain['complete'] or domain['members'] != [_history_membership(runs_dir, work_dir)]:
                raise HistoryError(f'cannot establish complete run history for storage domain: {path}')
    except OSError as error:
        raise HistoryError(f'cannot verify storage domain membership in {path}: {error}') from error


@contextmanager
def revision_gate(runs_dir, records_dir, work_dir):
    """Fence facade run admission and membership changes during revision maintenance.

    Keep both locks while checking settled history and applying its projection.
    Direct execution and readers outside the facade require separate quiescence.
    """
    if runs_dir is None:
        raise HistoryError('revision retention requires a runs_dir')
    runs_root = Path(runs_dir).resolve()
    records_root = Path(records_dir).resolve()
    ledger = runs_root / '_meta' / 'accepted.jsonl'
    membership = records_root / '.run-history' / 'lock'
    held = _REVISION_GATE_LOCKS.get()
    if held is not None and tuple(held) != (ledger, membership):
        raise HistoryError('revision gates cannot nest across storage domains')

    with ExitStack() as stack:
        try:
            ledger_stream = stack.enter_context(_history_lock(ledger, write=False))
            member_stream = stack.enter_context(_history_lock(membership, write=False))
        except OSError as error:
            raise HistoryError(f'cannot acquire revision maintenance gate for {runs_root}: {error}') from error

        # Borrow the held descriptors for nested readers, including when an
        # exclusive waiter arrives between entry and repeated verification.
        token = _REVISION_GATE_LOCKS.set({ledger: ledger_stream, membership: member_stream})
        try:
            validate_history_domain(records_root, runs_root, work_dir)
            yield
        finally:
            _REVISION_GATE_LOCKS.reset(token)


def slot(invocation_id):
    return sha256(invocation_id.encode()).hexdigest()


def selection_documents(directory, identifier):
    """Read Exec evidence through the consumer's durable execution binding."""
    from hedloom_run.execution import ExecutionError, read_document

    directory = Path(directory) / 'selections' / slot(identifier)
    link_path = directory / 'execution.json'
    link = read_json(link_path) if link_path.exists() else {}
    if any((directory / filename).exists() for filename in ('selection.json', 'workspace.json')):
        raise HistoryError('selection evidence requires an execution binding')
    if link:
        if link.get('invocation_id') != identifier:
            raise HistoryError('execution binding invocation mismatch')
        location = Path(link['location'])
        if not location.is_absolute() or location.name != link.get('execution_id'):
            raise HistoryError('invalid execution binding location')
        try:
            header = read_document(location / 'execution.json')
            if header.get('execution_id') != link['execution_id']:
                raise HistoryError('execution header identity mismatch')
            documents = []
            for filename in ('selection.json', 'workspace.json'):
                path = location / filename
                data = read_document(path) if path.exists() else {}
                if data:
                    if data.get('execution_id') != link['execution_id']:
                        raise HistoryError('execution selection identity mismatch')
                    data = {**data, 'invocation_id': identifier}
                documents.append(data)
            if documents[1] and not documents[0]:
                data = read_document(location / 'selection.json')
                if data.get('execution_id') != link['execution_id']:
                    raise HistoryError('execution selection identity mismatch')
                documents[0] = {**data, 'invocation_id': identifier}
            return (*documents, link)
        except ExecutionError as error:
            raise HistoryError(str(error)) from error
    return {}, {}, {}


def _worker_handshake(location, token, dask_worker=None):
    directory = Path(location) / 'preflight'
    if (directory / 'challenge').read_text() != token:
        raise HistoryError('history worker challenge mismatch')
    worker = dask_worker.address
    publish(directory / slot(worker), {'token': token, 'worker': worker}, immutable=True)
    return worker


def verify_workers(client, location):
    directory = Path(location) / 'preflight'
    mkdir(directory)
    token = uuid.uuid4().hex
    challenge = directory / 'challenge'
    with challenge.open('w') as handle:
        handle.write(token)
        handle.flush()
        os.fsync(handle.fileno())
    fsync_dir(directory)
    workers = client.run(_worker_handshake, str(location), token)
    for worker in workers.values():
        acknowledgement = read_json(directory / slot(worker))
        if acknowledgement != {'schema_version': SCHEMA, 'token': token, 'worker': worker}:
            raise HistoryError(f'history worker acknowledgement mismatch: {worker}')
    for child in directory.iterdir():
        child.unlink()
    directory.rmdir()
    fsync_dir(directory.parent)


class HistoryWriter:
    def __init__(self, site, name, study_name, document, options, client=None, *, reproducibility=None,
                 submission_id=None, runtime_id=None, preparation_pending=False):
        validate_name(name)
        addresses = invocation_addresses(document)
        if site.runs_dir is None:
            raise HistoryError('Hedloom submission requires Site.runs_dir / [study] runs_dir')
        root = Path(site.runs_dir).resolve()
        for other in (site.records_dir, site.work_dir):
            if other is not None:
                other = Path(other).resolve()
                if root == other or root in other.parents or other in root.parents:
                    raise HistoryError('runs_dir must not overlap record or workspace roots')
        mkdir(root)
        if (root / 'runs').exists() or (root / 'allocations').exists():
            raise HistoryError(f'{root} has the previous saved-run layout; migrate saved data manually before writing here')
        limit = os.pathconf(root, 'PC_NAME_MAX')
        if len(os.fsencode(name + '.1')) > limit:
            raise HistoryError('submission name and occurrence exceed filesystem component length')
        reservations = root / '_meta' / 'allocations' / name
        mkdir(reservations)
        number = 1
        while True:
            if len(os.fsencode(f'{name}.{number}')) > limit:
                raise HistoryError('submission name and occurrence exceed filesystem component length')
            try:
                (reservations / str(number)).mkdir()
                fsync_dir(reservations)
                location = root / f'{name}.{number}'
                try:
                    location.mkdir()
                    fsync_dir(root)
                except FileExistsError:
                    (reservations / str(number)).rmdir()
                    fsync_dir(reservations)
                    number += 1
                    continue
                break
            except FileExistsError:
                number += 1
        self.schema = 5 if any((op.get("implementation") or {}).get("kind") == "delegated"
                               for op in document.get("operations", ())) else SCHEMA
        self.run_id = f'{name}.{number}'
        self.location = root / self.run_id
        self.errors = []
        self.seq = 0
        self.append_failed = False
        self.outcomes = {}
        self.addresses = addresses
        self.records_dir = str(Path(site.records_dir).resolve())
        self.work_dir = site.work_dir
        self._history_domain_registered = False
        for identifier in addresses:
            mkdir(self.location / 'selections' / slot(identifier))
        # Establish no-overwrite publication capability before any body runs.
        probe = self.location / '.capability'
        publish(probe, {'probe': True}, immutable=True)
        probe.unlink()
        fsync_dir(self.location)
        publish(self.location / 'plan.json', document, exact=True)
        publish(self.location / 'addresses.json', {'addresses': addresses})
        if reproducibility is not None:
            publish(self.location / 'reproducibility.json', reproducibility, immutable=True)
        if client is not None:
            verify_workers(client, self.location)
        self._append('run_started', {})
        _publish_run_header(root, self.location, dict(schema_version=self.schema, run_id=self.run_id, name=name,
                occurrence=number, study_name=study_name, at=now(),
                records_dir=self.records_dir, work_dir=self.work_dir,
                options=options, submission_id=submission_id, runtime_id=runtime_id,
                reproducibility='reproducibility.json' if reproducibility is not None or preparation_pending else None))

    def prepared(self, reproducibility, bindings):
        """Preparation evidence must be durable before any execution binding."""
        publish(self.location / 'reproducibility.json', reproducibility, immutable=True)
        publish(self.location / 'bindings.json', {'bindings': bindings}, immutable=True)
        self._append('run_prepared', {})

    @property
    def reference(self):
        return RunReference(self.run_id, str(self.location))

    @property
    def descriptor(self):
        return HistoryPersistence(str(self.location), 'degraded' if self.errors else 'complete', tuple(self.errors))

    def degrade(self, error):
        message = str(error)
        if message not in self.errors:
            self.errors.append(message)
            try:
                publish(self.location / 'persistence.json',
                        {'status': 'degraded', 'errors': self.errors, 'at': now()})
            except Exception:
                pass  # Available in memory even when all storage is unavailable.
            try:
                warnings.warn(f'history persistence degraded for {self.run_id}: {message}', RuntimeWarning)
            except Exception:
                pass

    def register_history_domain(self):
        """Register storage membership before a run can create a workspace."""
        if not self._history_domain_registered:
            _register_history_domain(self.records_dir, self.location.parent, self.work_dir)
            self._history_domain_registered = True

    def bind_execution(self, invocation_id, handle, inputs=None):
        if invocation_id not in self.addresses:
            raise HistoryError('cannot bind an unknown invocation')
        self.register_history_domain()
        publish(self.location / 'selections' / slot(invocation_id) / 'execution.json',
                dict(invocation_id=invocation_id, execution_id=handle.execution_id,
                     location=handle.location, inputs=inputs or {}, at=now()), immutable=True)

    def bind_request(self, identifier, ref):
        if self.schema != 5:
            raise HistoryError("delegated references require history schema 5")
        self._append("request_selected", dict(invocation_id=identifier, request_id=ref.request_id,
                     record=ref.record, try_number=ref.try_number, workspace=str(ref.workspace),
                     status=ref.status))

    def _append(self, event, data):
        row = dict(schema_version=self.schema, seq=self.seq + 1, at=now(), event=event, data=data)
        with (self.location / 'events.jsonl').open('ab') as handle:
            handle.write((json.dumps(row, sort_keys=True) + '\n').encode())
            handle.flush()
            os.fsync(handle.fileno())
        fsync_dir(self.location)
        self.seq += 1

    def append(self, event, data):
        if self.append_failed:
            return
        try:
            self._append(event, data)
        except Exception as error:
            self.append_failed = True
            self.degrade(error)

    def observe(self, outcome):
        data = {key: getattr(outcome, key) for key in ('invocation_id', 'operation',
                'input_digest', 'placement', 'disposition', 'outcome', 'record', 'try_number', 'error', 'block_reason')}
        if self.schema == 5:
            data.update(request_id=outcome.request_id, stop_cause=outcome.stop_cause,
                        delivery_error=outcome.delivery_error)
        if outcome.outcome == 'succeeded':
            data.update(value=outcome.value,
                        artifacts={name: dict(artifact) for name, artifact in outcome.artifacts.items()})
        if outcome.executed_inputs is not None:
            data['executed_inputs'] = dict(outcome.executed_inputs)
        if outcome.try_started_at is not None:
            data['try_started_at'] = outcome.try_started_at
        for error in outcome.observation_errors:
            self.degrade(error)
        data['observation_errors'] = list(outcome.observation_errors)
        previous = self.outcomes.get(outcome.invocation_id)
        if previous is not None:
            if {key: value for key, value in previous.items()
                if key not in {'reference_provenance', 'execution'}} != data:
                self.degrade(f'conflicting outcomes for {outcome.invocation_id}')
            return
        data['execution'] = {}
        if outcome.record is not None:
            try:
                selected, workspace, link = selection_documents(self.location, outcome.invocation_id)
                data['execution'].update(execution_id=link.get('execution_id'),
                                         requested_inputs=link.get('inputs', {}))
                reference = (outcome.record, outcome.try_number)
                if selected:
                    if (selected['record'], selected['try_number']) != reference:
                        raise HistoryError(f'conflicting selected reference for {outcome.invocation_id}')
                    if workspace and (workspace['record'], workspace['try_number']) != reference:
                        raise HistoryError(f'conflicting workspace reference for {outcome.invocation_id}')
                    data['reference_provenance'] = 'live-selection'
                else:
                    data['reference_provenance'] = 'late-outcome'
                    self.degrade(f'live selection unavailable for {outcome.invocation_id}')
            except Exception as error:
                data['reference_provenance'] = 'late-outcome'
                self.degrade(error)
            selection = outcome.selection
            if selection is not None and selection.workspace_known:
                data['execution']['workspace'] = selection.workspace
        self.outcomes[outcome.invocation_id] = data
        self.append('invocation_outcome', data)

    def finish(self, report, *, state=None, error=None):
        for outcome in report.outcomes:
            try:
                self.observe(outcome)
            except Exception as persistence_error:
                self.degrade(persistence_error)
        missing = set(self.addresses) - self.outcomes.keys()
        if missing:
            self.degrade(f'unreported invocations: {sorted(missing)}')
        if not missing:
            self.append('run_finished', dict(succeeded=state == 'SUCCEEDED' if state is not None else report.succeeded,
                state=state or ('SUCCEEDED' if report.succeeded else 'FAILED'), error=error,
                history_status='degraded' if self.errors else 'complete', errors=self.errors))

    def failed(self, report, error, *, state='FAILED'):
        self.finish(report, state=state, error=error)

    def interrupted(self, error):
        partial = getattr(error, 'report', None)
        if partial:
            for outcome in partial.outcomes:
                try:
                    self.observe(outcome)
                except Exception as persistence_error:
                    self.degrade(persistence_error)
        self.degrade(f'completion unrecorded: {type(error).__name__}: {error}')
        self.append('submission_exception', {'error': str(error), 'errors': self.errors})


def read_events(path):
    try:
        raw = Path(path).read_bytes()
    except OSError as error:
        raise HistoryError(f'missing history events: {path}') from error
    incomplete = bool(raw and not raw.endswith(b'\n'))
    lines = raw.split(b'\n')[:-1]
    result = []
    for seq, line in enumerate(lines, 1):
        try:
            row = json.loads(line)
            if type(row['schema_version']) is not int or row['schema_version'] not in (SCHEMA, 5) or type(row['seq']) is not int or row['seq'] != seq:
                raise ValueError('unknown schema or sequence gap')
            if not isinstance(row['data'], dict) or not isinstance(row['at'], str):
                raise ValueError('invalid event envelope')
            if result and row['schema_version'] != result[0]['schema_version']:
                raise ValueError('mixed event schemas')
            if row['event'] == 'request_selected' and row['schema_version'] == 5:
                pass
            elif row['event'] not in {'run_started', 'run_prepared', 'invocation_outcome', 'run_finished', 'submission_exception'}:
                raise ValueError('unknown event')
        except (ValueError, KeyError, TypeError) as error:
            raise HistoryError(f'corrupt history event {seq} in {path}: {error}') from error
        result.append(row)
    return tuple(result), ('incomplete event tail',) if incomplete else ()
