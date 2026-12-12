import json
import multiprocessing
from pathlib import Path
from types import SimpleNamespace

import pytest

from hedloom import Site, operation, study
from hedloom import history
from hedloom.history import HistoryError, HistoryWriter, read_accepted_runs, validate_history_domain


@operation
def step():
    return None


@study(name='sequence-study')
def subject():
    step()


def _site(root, *, runs='runs', work='work'):
    return Site(records_dir=root / 'records', runs_dir=root / runs, work_dir=root / work)


def _write(root, name):
    return HistoryWriter(_site(root), name, 'sequence-study', {'invocations': []}, {})


def _accept_in_process(root, name):
    _write(Path(root), name)


def test_acceptance_sequences_across_names_and_processes(tmp_path):
    context = multiprocessing.get_context('spawn')
    names = ('zeta', 'alpha', 'alpha', 'middle')
    processes = [
        context.Process(target=_accept_in_process, args=(str(tmp_path), name))
        for name in names
    ]
    for process in processes:
        process.start()
    try:
        for process in processes:
            process.join(20)
            assert process.exitcode == 0
    finally:
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join()

    runs = tmp_path / 'runs'
    accepted = read_accepted_runs(runs)
    assert [sequence for sequence, _ in accepted] == [1, 2, 3, 4]
    assert {run_id for _, run_id in accepted} == {'zeta.1', 'alpha.1', 'alpha.2', 'middle.1'}
    for sequence, run_id in accepted:
        assert history.read_json(runs / run_id / 'run.json')['acceptance_sequence'] == sequence


def test_failed_publication_leaves_a_gap_and_torn_tail_can_resume(tmp_path, monkeypatch):
    first = _write(tmp_path, 'first')
    publish = history.publish

    def reject_header(path, *args, **kwargs):
        if path.name == 'run.json':
            raise OSError('interrupted run header')
        return publish(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(history, 'publish', reject_header)
        with pytest.raises(OSError, match='interrupted run header'):
            _write(tmp_path, 'interrupted')

    runs = tmp_path / 'runs'
    assert read_accepted_runs(runs) == ((1, first.run_id),)
    with (runs / '_meta' / 'accepted.jsonl').open('ab') as stream:
        stream.write(b'{"sequence":')
    with pytest.raises(HistoryError, match='incomplete acceptance entry'):
        read_accepted_runs(runs)

    third = _write(tmp_path, 'third')
    assert read_accepted_runs(runs) == ((1, first.run_id), (3, third.run_id))


@pytest.mark.parametrize('change', ['missing', 'wrong-sequence', 'missing-ledger'])
def test_accepted_history_cannot_be_silently_omitted(tmp_path, change):
    writer = _write(tmp_path, 'published')
    runs = tmp_path / 'runs'
    header = writer.location / 'run.json'
    if change == 'missing':
        header.unlink()
    elif change == 'wrong-sequence':
        header.write_text(json.dumps({**history.read_json(header), 'acceptance_sequence': 8}))
    else:
        (runs / '_meta' / 'accepted.jsonl').unlink()
    with pytest.raises(HistoryError, match='run.json|acceptance'):
        read_accepted_runs(runs)
    if change == 'missing-ledger':
        with pytest.raises(HistoryError, match='acceptance history is missing'):
            _write(tmp_path, 'new')


def _commit_binding(site):
    build = subject()
    writer = HistoryWriter(site, 'membership', build.name, build.plan.to_data(), {})
    identifier, = writer.addresses
    handle = SimpleNamespace(execution_id='execution', location='/executions/execution')
    writer.bind_execution(identifier, handle)


@pytest.mark.parametrize('other', [('other-runs', 'work'), ('runs', 'other-work')])
def test_revision_coverage_requires_unique_membership(tmp_path, other):
    site = _site(tmp_path)
    with pytest.raises(HistoryError, match='storage domain'):
        validate_history_domain(site.records_dir, site.runs_dir, site.work_dir)

    _commit_binding(site)
    validate_history_domain(site.records_dir, site.runs_dir, site.work_dir)

    _commit_binding(_site(tmp_path, runs=other[0], work=other[1]))
    with pytest.raises(HistoryError, match='complete run history'):
        validate_history_domain(site.records_dir, site.runs_dir, site.work_dir)


def test_legacy_record_root_is_ineligible_for_revision_coverage(tmp_path):
    site = _site(tmp_path)
    (Path(site.records_dir) / 'preexisting-record').mkdir(parents=True)
    _commit_binding(site)
    with pytest.raises(HistoryError, match='complete run history'):
        validate_history_domain(site.records_dir, site.runs_dir, site.work_dir)
