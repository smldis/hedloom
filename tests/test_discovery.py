
from runtime_helpers import run_study
from dataclasses import replace
from pathlib import Path
import json
import multiprocessing
import os
import shutil
import subprocess
import sys
import pytest

from hedloom import Site, operation, study, returned, file, parameter, RunHistory
from hedloom.history import HistoryError, HistoryWriter, read_events, publish, parse_run_id


@operation(outputs={'answer': returned()})
def answer():
    return {'answer': None}


@study(name='definition')
def subject():
    return answer()


def site_for(path):
    return Site(records_dir=str(path / 'records'), runs_dir=str(path / 'history'))


def allocate(root, queue):
    writer = HistoryWriter(site_for(Path(root)), 'experiment.2', 'empty',
                           {'invocations': [], 'boundaries': []}, {})
    queue.put(writer.run_id)


def test_allocator_processes_reserved_gaps_and_partial_preparation(tmp_path):
    context = multiprocessing.get_context('spawn')
    queue = context.Queue()
    processes = [context.Process(target=allocate, args=(str(tmp_path), queue)) for _ in range(4)]
    for process in processes: process.start()
    try:
        names = {queue.get(timeout=20) for _ in processes}
        assert names == {f'experiment.2.{i}' for i in range(1, 5)}
    finally:
        for process in processes:
            process.join(20)
            if process.is_alive(): process.kill(); process.join()
            assert process.exitcode == 0
    reserved = tmp_path / 'history' / '_meta' / 'allocations' / 'experiment.2' / '5'
    reserved.mkdir()
    writer = HistoryWriter(site_for(tmp_path), 'experiment.2', 'empty', {'invocations': []}, {})
    assert writer.run_id == 'experiment.2.6'
    assert RunHistory(tmp_path / 'history').preparations() == (str(reserved),)
    assert parse_run_id('experiment.2.6') == ('experiment.2', 6)


def test_allocator_skips_an_existing_run_directory_without_a_reservation(tmp_path):
    occupied = tmp_path / 'runs' / 'experiment.1'
    occupied.mkdir(parents=True)
    site = Site(records_dir=str(tmp_path / 'records'), runs_dir=str(tmp_path / 'runs'))
    writer = HistoryWriter(site, 'experiment', 'empty', {'invocations': []}, {})
    assert writer.run_id == 'experiment.2'
    assert occupied.is_dir()
    assert not (tmp_path / 'runs' / '_meta' / 'allocations' / 'experiment' / '1').exists()


@pytest.mark.parametrize('name', ['', ' has-space', '../escape', 'a/b', '_private'])
def test_invalid_names_refuse(tmp_path, name):
    with pytest.raises(HistoryError):
        run_study(subject(), site=site_for(tmp_path), name=name)
    assert not (tmp_path / 'records').exists()


def test_required_configuration_and_overlap(tmp_path):
    missing = run_study(subject(), site=Site(records_dir=str(tmp_path / 'records')), name='missing')
    assert missing.state == 'REJECTED' and 'runs_dir' in missing.error
    overlap = run_study(subject(),
                        site=Site(records_dir=str(tmp_path), runs_dir=str(tmp_path / 'nested')),
                        name='overlap')
    assert overlap.state == 'REJECTED' and 'overlap' in overlap.error
    assert not (tmp_path / 'records').exists()


def test_separate_histories_reuse_exact_reference_and_none(tmp_path):
    site = site_for(tmp_path)
    first = run_study(subject(), site=site, name='chosen')
    @study(name='other-definition')
    def other(): return answer.named('renamed')()
    second = run_study(other(), site=site, name='chosen')
    assert (first.run_id, second.run_id) == ('chosen.1', 'chosen.2')
    assert first['answer.1'].record == second['renamed'].record
    assert second['renamed'].reused
    history = RunHistory(site.runs_dir)
    assert [row.run_id for row in history.list_runs(name='chosen')] == ['chosen.2', 'chosen.1']
    saved = history.outputs(first.run_id)['output']
    assert saved['available'] and saved['accessible'] and saved['value'] is None
    assert saved['artifact']['identity'] == first['answer.1'].artifacts['answer']['identity']
    assert first.history.status == second.history.status == 'complete'
    before = {str(path): path.stat().st_mtime_ns for path in tmp_path.rglob('*')}
    history.read_run(first.run_id)
    journal_path = Path(site.records_dir) / f"{first['answer.1'].record}.jsonl"
    assert history.resolve_path(first.run_id, 'answer.1', journal=True) == str(journal_path)
    from hedloom.discovery import list_attempts
    assert len(list_attempts(site.records_dir)) == 1
    after = {str(path): path.stat().st_mtime_ns for path in tmp_path.rglob('*')}
    assert before == after


def test_saved_exports_survive_corrupt_and_recreated_journal(tmp_path, capsys):
    from hedloom.cli import main

    source = tmp_path / 'mutable-source'
    source.write_text('first')

    @operation(config={'path': parameter(str)}, outputs={'value': returned()})
    def consume(path):
        return {'value': Path(path).read_text()}

    @study
    def build():
        return consume.named('consume')(path=str(source))

    site = Site(work_dir=str(tmp_path / 'work'), runs_dir=str(tmp_path / 'history'))
    first = run_study(build(), site=site, name='replacement')
    history = RunHistory(site.runs_dir)
    original = history.outputs(first.run_id)['output']
    assert original['available'] and original['value'] == 'first'
    journal = Path(history.resolve_path(first.run_id, 'consume', journal=True))
    journal.write_text('malformed journal\n')
    assert history.outputs(first.run_id)['output'] == original
    assert history.read_run(first.run_id).run_reported_outcome == 'succeeded'

    shutil.rmtree(site.work_dir)
    assert history.outputs(first.run_id)['output'] == original
    with pytest.raises(HistoryError, match='journal missing or inaccessible'):
        history.resolve_path(first.run_id, 'consume', journal=True)

    # A reset of the attempt store allows the same identity and try number
    # to be allocated again, with different evidence for the same declaration.
    source.write_text('second')
    second = run_study(build(), site=site, name='replacement')
    assert second.succeeded
    assert first['consume'].record == second['consume'].record
    assert first['consume'].try_number == second['consume'].try_number == 0
    assert history.outputs(second.run_id)['output']['value'] == 'second'
    assert history.outputs(first.run_id)['output'] == original
    capsys.readouterr()
    for location in ('--journal', '--workspace'):
        arguments = ['--runs-dir', site.runs_dir, '--invocation', 'consume', location]
        assert main(['runs', 'path', first.run_id, *arguments]) == 2
        refused = capsys.readouterr()
        assert refused.out == '' and refused.err
        assert main(['runs', 'path', second.run_id, *arguments]) == 0
        path = Path(capsys.readouterr().out.strip())
        assert path.is_absolute() and path.exists()


def test_saved_run_tree_and_metadata_are_direct_and_versioned(tmp_path):
    site = Site(records_dir=str(tmp_path / 'records'),
                work_dir=str(tmp_path / 'work'), runs_dir=str(tmp_path / 'runs'))
    run = run_study(subject(), site=site, name='layout')
    location = tmp_path / 'runs' / run.run_id
    assert Path(run.history.location) == location
    assert (location / 'plan.json').is_file()
    assert (location / 'run.json').is_file()
    assert (tmp_path / 'runs' / '_meta' / 'allocations' / 'layout' / '1').is_dir()
    assert (tmp_path / 'runs' / '_meta' / 'executions').is_dir()
    assert not (tmp_path / 'runs' / 'runs').exists()
    header = json.loads((location / 'run.json').read_text())
    assert header['schema_version'] == 5
    assert header['records_dir'] == site.records_dir
    assert header['work_dir'] == site.work_dir
    assert [item.run_id for item in RunHistory(site.runs_dir).list_runs()] == [run.run_id]


def test_previous_run_tree_refuses_without_writing(tmp_path):
    site = Site(records_dir=str(tmp_path / 'records'), runs_dir=str(tmp_path / 'runs'))
    old = tmp_path / 'runs' / 'runs' / 'old.1'
    old.mkdir(parents=True)
    with pytest.raises(HistoryError, match='previous saved-run layout'):
        RunHistory(site.runs_dir)
    result = run_study(subject(), site=site, name='new')
    assert result.state == 'REJECTED' and 'previous saved-run layout' in result.error
    assert not (tmp_path / 'records').exists()
    assert old.is_dir()


def test_reuse_reporting_and_history_keep_public_and_selection_vocabularies(tmp_path, capsys):
    from hedloom.history import selection_documents
    from hedloom.runtime import runtime

    site = site_for(tmp_path)
    first = run_study(subject(), site=site, name='reporting')
    second = run_study(subject(), site=site, name='reporting', watch=True)
    item = second.report.outcomes[0]
    assert first.report.outcomes[0].disposition == 'claimed'
    assert first.report.outcomes[0].ran
    assert item.disposition == 'reused' and item.reused and not item.ran
    assert second.report.reused == (item,) and second.report.ran == ()
    assert 'reused' in second.summary() and 'completed' not in second.summary()
    live = capsys.readouterr().out
    assert 'reused' in live and 'completed' not in live

    location = Path(second.history.location)
    log = location / 'events.jsonl'
    events = [json.loads(line) for line in log.read_text().splitlines()]
    outcome = next(row['data'] for row in events if row['event'] == 'invocation_outcome')
    assert outcome['disposition'] == 'reused'
    selection, _, _ = selection_documents(location, item.invocation_id)
    assert selection['disposition'] == 'completed'
    assert (selection['record'], selection['try_number']) == (item.record, item.try_number)

    # Inspecting a saved run never rewrites its evidence.
    historical = log.read_bytes()
    assert RunHistory(site.runs_dir).read_run(second.run_id).run_id == second.run_id
    assert log.read_bytes() == historical


def test_torn_tail_corruption_and_unknown_schema(tmp_path):
    run = run_study(subject(), site=site_for(tmp_path), name='tail')
    location = Path(run.history.location)
    log = location / 'events.jsonl'
    original = log.read_bytes()
    log.write_bytes(original + b'{"seq":')
    snapshot = RunHistory(tmp_path / 'history').read_run(run.run_id)
    assert snapshot.history_status == 'degraded'
    assert 'incomplete event tail' in snapshot.diagnostics
    log.write_bytes(original + b'{}\n')
    with pytest.raises(HistoryError, match='corrupt'):
        read_events(log)
    rows = [json.loads(row) for row in original.splitlines()]
    assert all(row['schema_version'] == 5 for row in rows)
    rows[-1]['schema_version'] = 4
    log.write_text(''.join(json.dumps(row) + '\n' for row in rows))
    with pytest.raises(HistoryError, match='corrupt'):
        read_events(log)
    log.write_bytes(original)
    header = json.loads((location / 'run.json').read_text())
    header['schema_version'] = 4
    (location / 'run.json').write_text(json.dumps(header))
    with pytest.raises(HistoryError, match='incompatible'):
        RunHistory(tmp_path / 'history').read_run(run.run_id)


def test_selection_write_failure_continues_and_returns_diagnostics(tmp_path, monkeypatch):
    import hedloom_run.execution as execution
    real = execution.write_document
    def fail(path, data, **kwargs):
        if Path(path).name == 'selection.json':
            raise OSError('injected selection failure')
        return real(path, data, **kwargs)
    monkeypatch.setattr(execution, 'write_document', fail)
    with pytest.warns(RuntimeWarning, match='history persistence degraded'):
        run = run_study(subject(), site=site_for(tmp_path), name='degraded')
    assert run.succeeded and run.history.status == 'degraded'
    assert run.report.outcomes[0].observation_errors
    snapshot = RunHistory(tmp_path / 'history').read_run(run.run_id)
    assert snapshot.invocations[0].record == run.report.outcomes[0].record
    assert snapshot.history_status == 'degraded'


def test_initial_failure_executes_nothing(tmp_path, monkeypatch):
    import hedloom.history as history
    def fail(*args, **kwargs):
        raise OSError('initial failure')
    monkeypatch.setattr(history, 'publish', fail)
    result = run_study(subject(), site=site_for(tmp_path), name='fail')
    assert result.state == 'REJECTED' and 'initial failure' in result.error
    assert not (tmp_path / 'records').exists()


def test_append_failure_stops_appending_and_keeps_outcomes(tmp_path, monkeypatch):
    real = HistoryWriter._append
    calls = []
    def append(self, event, data):
        calls.append(event)
        if event == 'invocation_outcome':
            with (self.location / 'events.jsonl').open('ab') as handle: handle.write(b'{')
            raise OSError('torn append')
        return real(self, event, data)
    monkeypatch.setattr(HistoryWriter, '_append', append)
    with pytest.warns(RuntimeWarning):
        run = run_study(subject(), site=site_for(tmp_path), name='append')
    assert run.succeeded and run.history.status == 'degraded'
    assert calls == ['run_started', 'run_prepared', 'invocation_outcome']
    assert RunHistory(tmp_path / 'history').read_run(run.run_id).run_reported_outcome == 'unreported'


def test_worker_visibility_failure_refuses_before_compute(tmp_path, monkeypatch):
    import hedloom.history as history
    def invisible(*args, **kwargs):
        raise OSError('worker cannot see history')
    monkeypatch.setattr(history, '_worker_handshake', invisible)
    result = run_study(subject(), site=site_for(tmp_path), name='invisible')
    assert result.state == 'REJECTED' and 'worker cannot see history' in result.error
    assert not (tmp_path / 'records').exists()


def test_immutable_publication_conflicts(tmp_path):
    path = tmp_path / 'selection.json'
    publish(path, {'record': 'a', 'at': 'first'}, immutable=True)
    publish(path, {'record': 'a', 'at': 'later'}, immutable=True)
    with pytest.raises(HistoryError, match='conflicting'):
        publish(path, {'record': 'b'}, immutable=True)


@pytest.mark.parametrize('terminate', [False, True])
def test_live_discovery_from_separate_process_before_body_returns(tmp_path, terminate):
    """A pipe barrier, not a sleep, proves discovery happens before completion."""
    script = tmp_path / 'producer.py'
    script.write_text('''
import os, sys
from pathlib import Path
from hedloom import Site, operation, study, file, runtime
ready, release, root = sys.argv[1:]
@operation(outputs={"partial": file("partial.txt")})
def waiting(out):
    out.partial.write_text("visible before return")
    with open(ready, 'w') as signal: signal.write('ready\\n')
    with open(release) as barrier:
        if barrier.read(1) != 'x': raise RuntimeError('barrier failed')
@study(name="live-definition")
def build(): return waiting()
site=Site(records_dir=str(Path(root)/'records'), work_dir=str(Path(root)/'work'), runs_dir=str(Path(root)/'history'))
with runtime(site) as live:
    run=live.submit(build(),name='live-inspection').wait()
assert run.succeeded and run.history.status=='complete', run.history
''')
    ready, release = tmp_path / 'ready', tmp_path / 'release'
    os.mkfifo(ready); os.mkfifo(release)
    # Nonblocking reader lets the parent impose a bounded deadline on readiness.
    import select
    fd = os.open(ready, os.O_RDONLY | os.O_NONBLOCK)
    process = subprocess.Popen([sys.executable, str(script), str(ready), str(release), str(tmp_path)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        assert select.select([fd], [], [], 30)[0], 'producer readiness timed out'
        assert os.read(fd, 100) == b'ready\n'
        profile = tmp_path / 'site.toml'
        profile.write_text('[study]\nrecords_dir="records"\nwork_dir="work"\nruns_dir="history"\n')
        command = [sys.executable, '-m', 'hedloom.cli', 'runs']
        listing = subprocess.run([*command, 'list', '--site', str(profile), '--json'], capture_output=True, text=True, timeout=15, check=True)
        assert json.loads(listing.stdout)['runs'][0]['run_id'] == 'live-inspection.1'
        path = subprocess.run([*command, 'path', '--site', str(profile), 'live-inspection.1', '--invocation', 'waiting.1', '--workspace'], capture_output=True, text=True, timeout=15, check=True)
        assert path.stdout == str(tmp_path / 'work' / Path(path.stdout.strip()).name) + '\n'
        assert (Path(path.stdout.strip()) / 'partial.txt').read_text() == 'visible before return'
        row = RunHistory(tmp_path / 'history').read_run('live-inspection.1')
        assert row.run_reported_outcome == 'unreported'
        assert row.invocations[0].run_reported_outcome == 'unreported'
        assert process.poll() is None
        if terminate:
            process.kill()
            process.communicate(timeout=10)
            interrupted = RunHistory(tmp_path / 'history').read_run('live-inspection.1')
            assert interrupted.history_status == 'incomplete'
            # A later external recovery can publish terminal Exec evidence, but
            # cannot invent a completion report from the deceased consumer.
            from hedloom_exec.journal import AttemptJournal
            selected = interrupted.invocations[0]
            journal = AttemptJournal(tmp_path / 'records', selected.record)
            with journal.claim():
                journal.publish_terminal(try_number=selected.try_number,
                                         outcome='succeeded', manifest={})
            recovered = RunHistory(tmp_path / 'history').read_run('live-inspection.1')
            assert recovered.run_reported_outcome == 'unreported'
            assert recovered.invocations[0].selected_execution_state == 'succeeded'
            return
        with release.open('w') as barrier: barrier.write('x')
        stdout, stderr = process.communicate(timeout=30)
        assert process.returncode == 0, stderr.decode()
        assert RunHistory(tmp_path / 'history').read_run('live-inspection.1').history_status == 'complete'
    finally:
        os.close(fd)
        if process.poll() is None:
            process.kill(); process.communicate(timeout=10)


def test_addresses_ambiguity_slash_and_preflight(tmp_path):
    from hedloom import flow
    @flow
    def scope(): return answer.named('leaf')()
    @study(name='addresses')
    def build():
        scope.named('left')()
        scope.named('right')()
        answer.named('a/b')()
    run = run_study(build(), site=site_for(tmp_path), name='addresses')
    with pytest.raises(KeyError, match='left/leaf.*right/leaf'):
        run['leaf']
    assert run['left/leaf'].outcome == 'succeeded'
    assert run['a%2Fb'].outcome == 'succeeded'
    with pytest.raises(KeyError, match='only %2F'):
        run['a%252Fb']


def test_postselection_refusal_keeps_reference(tmp_path):
    from hedloom import shell
    from hedloom_exec.transport import SubmissionRefused
    class Refusing:
        name = 'refusing'
        discovery_is_authoritative = True
        def submit(self, identity, bundle):
            raise SubmissionRefused('after allocation')
    @operation(outputs={'answer': returned()})
    def refuse_command():
        return shell('true')
    @study
    def refusing_study():
        return refuse_command()
    site = replace(site_for(tmp_path), transports={'local': Refusing()})
    result = run_study(refusing_study(), site=site, name='refused')
    row = result.report.outcomes[0]
    assert row.outcome == 'failed' and row.record and row.try_number == 0


def test_terminal_history_precedes_retention(tmp_path, monkeypatch):
    from importlib import import_module
    seen = []
    def retention(site, report):
        assert RunHistory(site.runs_dir).read_run('retention.1').history_status == 'complete'
        seen.append(site)
    monkeypatch.setattr(import_module('hedloom.runtime'), '_apply_automatic_retention', retention)
    site = site_for(tmp_path)
    run = run_study(subject(), site=site, name='retention')
    assert run.succeeded and seen == [site]


def test_old_run_never_redirects_when_standing_changes(tmp_path):
    from hedloom_exec.journal import AttemptJournal
    run = run_study(subject(), site=site_for(tmp_path), name='original')
    outcome = run['answer.1']
    journal = AttemptJournal(tmp_path / 'records', outcome.record)
    with journal.claim():
        number = journal.begin_try()
        journal.publish_terminal(try_number=number, outcome='succeeded', manifest={'value': 99})
    history = RunHistory(tmp_path / 'history')
    assert history.read_run(run.run_id).invocations[0].try_number == outcome.try_number
    assert history.outputs(run.run_id)['output']['value'] is None
    from hedloom.discovery import list_attempts
    assert {row['try_number'] for row in list_attempts(tmp_path / 'records')} == {0, 1}


def test_absent_vs_reclaimed_workspace_and_path_stdout(tmp_path, capsys):
    from hedloom_exec.journal import AttemptJournal
    from hedloom.cli import main
    run = run_study(subject(), site=site_for(tmp_path), name='payload')
    history = RunHistory(tmp_path / 'history')
    row = history.read_run(run.run_id).invocations[0]
    workspace = Path(row.workspace)
    # Value-only output has no files in this workspace.
    shutil.rmtree(workspace)
    assert history.read_run(run.run_id).invocations[0].workspace_status == 'missing'
    journal = AttemptJournal(tmp_path / 'records', row.record)
    with journal.claim():
        journal.append('workspace_removed', **{'try': row.try_number, 'workspace': str(workspace)})
    assert history.read_run(run.run_id).invocations[0].workspace_status == 'reclaimed'
    profile = tmp_path / 'site.toml'
    profile.write_text('[study]\nrecords_dir="records"\nruns_dir="history"\n')
    assert main(['runs', 'path', '--site', str(profile), run.run_id, '--invocation', 'answer.1', '--workspace']) == 2
    captured = capsys.readouterr()
    assert captured.out == '' and 'reclaimed' in captured.err


def test_no_workspace_is_explicit(tmp_path):
    @operation
    def nothing(): pass
    @study(name='nothing-definition')
    def build(): nothing()
    run = run_study(build(), site=site_for(tmp_path), name='nothing')
    row = RunHistory(tmp_path / 'history').read_run(run.run_id).invocations[0]
    assert row.workspace_status == 'no-workspace' and row.workspace is None


def test_site_transformations_keep_runs_dir(tmp_path):
    profile = tmp_path / 'site.toml'
    profile.write_text('[study]\nrecords_dir="records"\nwork_dir="work"\nruns_dir="history"\n')
    site = Site.from_file(profile)
    assert site.runs_dir == str(tmp_path / 'history')
    assert site.overridden({'kernel': {'threads': 2}}).runs_dir == site.runs_dir
    assert site.served_in_process().runs_dir == site.runs_dir
    assert site.with_transports().runs_dir == site.runs_dir


def test_preselection_refusal_publishes_no_link(tmp_path):
    from hedloom import named_policy
    @operation(policy=named_policy('unavailable')())
    def missing(): pass
    @study(name='refused-definition')
    def build(): missing()
    run = run_study(build(), site=site_for(tmp_path), name='refused')
    row = RunHistory(tmp_path / 'history').read_run(run.run_id).invocations[0]
    assert row.run_reported_outcome == 'failed' and row.record is None


def test_reused_workspace_comes_from_receipt_not_new_site_root(tmp_path):
    first_site = replace(site_for(tmp_path), work_dir=str(tmp_path / 'original-work'))
    first = run_study(subject(), site=first_site, name='first')
    second_site = replace(first_site, work_dir=str(tmp_path / 'new-work'))
    second = run_study(subject(), site=second_site, name='second')
    history = RunHistory(first_site.runs_dir)
    assert second['answer.1'].reused
    assert history.resolve_path(first.run_id, 'answer.1', workspace=True) == history.resolve_path(second.run_id, 'answer.1', workspace=True)
    assert {path.name for path in (tmp_path / 'new-work').iterdir()} == {'.run-history'}


def test_cli_runs_dir_matches_site_without_writing(tmp_path, capsys, monkeypatch):
    from hedloom.cli import main
    site = site_for(tmp_path)
    run = run_study(subject(), site=site, name='cli-history')
    profile = tmp_path / 'site.toml'
    profile.write_text('[study]\nrecords_dir="records"\nruns_dir="history"\n')
    monkeypatch.chdir(tmp_path)
    capsys.readouterr()
    before = {str(p): p.stat().st_mtime_ns for p in tmp_path.rglob('*')}
    for arguments in (
        ['list', '--name', 'cli-history', '--json'],
        ['show', run.run_id, '--json'],
        ['show', run.run_id, '--invocation', 'answer.1', '--json'],
        ['path', run.run_id, '--invocation', 'answer.1', '--workspace'],
        ['path', run.run_id, '--invocation', 'answer.1', '--journal'],
    ):
        assert main(['runs', *arguments, '--site', str(profile)]) == 0
        expected = capsys.readouterr()
        assert main(['runs', *arguments, '--runs-dir', 'history']) == 0
        actual = capsys.readouterr()
        assert actual.out == expected.out
        assert actual.err == expected.err == ''
    after = {str(p): p.stat().st_mtime_ns for p in tmp_path.rglob('*')}
    assert before == after


@pytest.mark.parametrize('arguments', [
    ['list'], ['show', 'test.1'],
    ['path', 'test.1', '--invocation', 'answer.1', '--workspace'],
])
@pytest.mark.parametrize('source', [[], ['--site', 'site.toml', '--runs-dir', 'history']])
def test_cli_runs_requires_one_history_source(arguments, source):
    from hedloom.cli import main
    with pytest.raises(SystemExit) as error:
        main(['runs', *arguments, *source])
    assert error.value.code == 2


def test_cli_runs_dir_missing_run_reports_error_without_writing(tmp_path, capsys):
    from hedloom.cli import main
    root = tmp_path / 'absent'
    assert main(['runs', 'show', 'missing.1', '--runs-dir', str(root)]) == 2
    captured = capsys.readouterr()
    assert captured.out == ''
    assert 'hedloom runs:' in captured.err
    assert not root.exists()
