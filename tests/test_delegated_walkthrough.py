"""The two-draft review walkthrough through the public authoring and Run APIs."""

import json
from pathlib import Path
import subprocess
import sys
import time

import pytest

from hedloom import (
    OutputUnavailable, Reproducibility, RunHistory, Site, address, artifact,
    delegated, file, input_artifact, operation, parameter, request, requests,
    returned, runtime, study,
)


DOCUMENT = artifact('document')
GUIDE = artifact('guide')
REPORT = artifact('report')
SUMMARY = artifact('summary')
DISABLED = Reproducibility(enabled=False)
REVIEWS = {'review-a', 'review-b'}


@operation(config={'text': parameter(str)},
           outputs={'draft': file('draft.txt', kind=DOCUMENT, identity='content')})
def prepare(out, text):
    out.draft.write_text(text)


review = delegated(name='review', inputs={'draft': DOCUMENT, 'guide': GUIDE},
                   outputs={'report': file('review.txt', kind=REPORT, identity='content')})
literal_review = delegated(name='literal_review', inputs={'draft': DOCUMENT},
                           config={'guide': parameter(str)},
                           outputs={'report': file('review.txt', kind=REPORT, identity='content')})
fresh_review = delegated(name='fresh_review', inputs={'draft': DOCUMENT, 'guide': GUIDE},
                         outputs={'report': file('review.txt', kind=REPORT, identity='content')},
                         execution='each_submission')


@operation(inputs={'report': REPORT}, config={'marker': parameter(str)},
           outputs={'out': returned(kind=SUMMARY)})
def summarize(report, marker):
    with Path(marker).open('a') as log:
        log.write('summary\n')
    return {'out': Path(report).read_text()}


@operation(inputs={'a': SUMMARY, 'b': SUMMARY}, config={'marker': parameter(str)},
           outputs={'report': returned()})
def compare(a, b, marker):
    with Path(marker).open('a') as log:
        log.write('comparison\n')
    return {'report': [a, b]}


@operation(outputs={'value': returned()})
def unrelated_work():
    return {'value': 42}


@study
def unrelated():
    return unrelated_work()


@study
def pair(a, b, markers, *, literal=None, fresh=False):
    draft_a = prepare.named('prepare-a')(text=a).draft
    draft_b = prepare.named('prepare-b')(text=b).draft
    if literal is None:
        guide = input_artifact(address('project', 'review.md'), artifact=GUIDE)
        selected = fresh_review if fresh else review
    else:
        guide = literal
        selected = literal_review
    reviewed_a = selected.named('review-a')(draft=draft_a, guide=guide).report
    reviewed_b = selected.named('review-b')(draft=draft_b, guide=guide).report
    summary_a = summarize.named('summary-a')(reviewed_a, marker=str(Path(markers) / 'a')).out
    summary_b = summarize.named('summary-b')(reviewed_b, marker=str(Path(markers) / 'b')).out
    comparison = compare.named('compare')(summary_a, summary_b,
                                         marker=str(Path(markers) / 'compare')).report
    return {'a': reviewed_a, 'b': reviewed_b, 'comparison': comparison}


@pytest.fixture
def project(tmp_path):
    (tmp_path / 'review.md').write_text('Guide 1')
    site = Site(records_dir=str(tmp_path / 'records'), work_dir=str(tmp_path / 'work'),
                runs_dir=str(tmp_path / 'runs'), address_spaces={'project': str(tmp_path)},
                placements={'local': 1}, threads=1)
    return site, tmp_path


def until(predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('timed out waiting for review walkthrough')
        time.sleep(.02)


def pending(run, addresses):
    until(lambda: set(run.snapshot().pending_requests) == set(addresses))
    return dict(run.snapshot().pending_requests)


def publish(work, text):
    """Use the file-only contract, with response publication as the last action."""
    script = '''
from hashlib import blake2b
import json
from pathlib import Path
import sys
workspace = Path(sys.argv[1])
request = json.loads((workspace / 'request.json').read_text())
payload = sys.argv[2].encode()
(workspace / request['outputs']['report']['path']).write_bytes(payload)
response = {'request_id': request['request_id'], 'outputs': {'report': {
    'bytes': len(payload), 'digest': 'blake2b-256:' + blake2b(payload, digest_size=32).hexdigest()}}}
temporary = workspace / 'response.tmp'
temporary.write_text(json.dumps(response))
temporary.replace(workspace / 'response.json')
'''
    subprocess.run([sys.executable, '-I', '-c', script, str(work.workspace), text], check=True)


def calls(root, marker):
    path = root / marker
    return len(path.read_text().splitlines()) if path.exists() else 0


def completed(run):
    try:
        return run.result(20)
    finally:
        run.stop()


def selected(result, address):
    row = result[address]
    return row.record, row.try_number


def test_pair_offline_response_reconciliation_and_revision_reuse(project):
    site, root = project
    subject = pair('Draft A', 'Draft B', str(root))
    with runtime(site) as owner:
        first = owner.submit(subject, name='offline', reproducibility=DISABLED)
        try:
            opened = pending(first, REVIEWS)
            # Both reviews can wait while the only worker executes another Study.
            assert owner.submit(unrelated(), name='unrelated', reproducibility=DISABLED).result(20).value == 42
            assert all(calls(root, marker) == 0 for marker in ('a', 'b', 'compare'))
            assert not first.done()
        finally:
            first.stop()
            stopped = first.wait(20)
    assert stopped.state == 'STOPPED'
    assert all(request(site, item.request_id).status == 'pending' for item in opened.values())

    # No Runtime is alive. Publish A using a separate Python process with stdlib only.
    publish(opened['review-a'], 'recommend rejection')
    assert all(calls(root, marker) == 0 for marker in ('a', 'b', 'compare'))

    with runtime(site) as owner:
        second = owner.submit(subject, name='resumed', reproducibility=DISABLED)
        try:
            remaining = pending(second, {'review-b'})
            assert remaining['review-b'].request_id == opened['review-b'].request_id
            until(lambda: calls(root, 'a') == 1)
            assert calls(root, 'b') == calls(root, 'compare') == 0
            assert not second.done()
            publish(remaining['review-b'], 'recommend acceptance')
            complete = second.result(20)
            assert complete.outputs['comparison'].value == ['recommend rejection', 'recommend acceptance']
            assert all(calls(root, marker) == 1 for marker in ('a', 'b', 'compare'))
            for name in REVIEWS:
                saved_request = request(site, opened[name].request_id)
                assert saved_request.status == 'resolved'
                assert selected(complete, name) == (saved_request.record, saved_request.try_number)
                declaration = json.loads((saved_request.workspace / 'request.json').read_text())
                suffix = name[-1]
                draft = saved_request.workspace / declaration['inputs']['draft']['path']
                guide = saved_request.workspace / declaration['inputs']['guide']['path']
                assert draft.is_symlink() and draft.read_text() == 'Draft ' + suffix.upper()
                assert guide.is_symlink() and guide.read_text() == 'Guide 1'
                assert complete.outputs[suffix].path.read_text() == (
                    'recommend rejection' if suffix == 'a' else 'recommend acceptance')
            # Reading prior results and the stopped consumer needs no Study object.
            history = RunHistory(site.runs_dir)
            assert history.read_run(stopped.run_id).run_reported_outcome == 'stopped'
            assert history.read_run(complete.run_id).run_reported_outcome == 'succeeded'
            for name in REVIEWS:
                row = history.invocation(complete.run_id, name)
                assert (row.record, row.try_number) == selected(complete, name)
            assert history.outputs(complete.run_id)['comparison']['value'] == complete.outputs['comparison'].value
            original_ids = {item.request_id for item in opened.values()}
            assert {item.request_id for item in requests(site)} == original_ids

            # README edits and writable report edits are irrelevant to accepted evidence.
            a = opened['review-a'].workspace
            (a / 'README.md').write_text('Resolver notes')
            declaration = json.loads((a / 'request.json').read_text())
            (a / declaration['outputs']['report']['path']).write_text('changed working file')
            again = completed(owner.submit(subject, name='unchanged', reproducibility=DISABLED))
            assert all(again[name].reused for name in REVIEWS | {'summary-a', 'summary-b', 'compare'})
            assert again.outputs['a'].path.read_text() == 'recommend rejection'
            assert all(calls(root, marker) == 1 for marker in ('a', 'b', 'compare'))
            assert {item.request_id for item in requests(site)} == original_ids
        finally:
            second.stop()

        revised = owner.submit(pair('Draft A', 'Revised B', str(root)), name='new-b', reproducibility=DISABLED)
        try:
            changed = pending(revised, {'review-b'})
            assert changed['review-b'].request_id not in original_ids
            publish(changed['review-b'], 'revised answer')
            revised_result = revised.result(20)
            assert revised_result['review-a'].reused and revised_result['summary-a'].reused
            assert revised_result.outputs['comparison'].value == ['recommend rejection', 'revised answer']
            assert calls(root, 'a') == 1 and calls(root, 'b') == calls(root, 'compare') == 2
        finally:
            revised.stop()

        (root / 'review.md').write_text('Guide 2')
        new_guide = owner.submit(pair('Draft A', 'Revised B', str(root)), name='new-guide', reproducibility=DISABLED)
        try:
            changed_guide = pending(new_guide, REVIEWS)
            assert all(item.request_id not in original_ids | {changed['review-b'].request_id}
                       for item in changed_guide.values())
            for name, item in changed_guide.items():
                publish(item, f'guide 2 {name}')
            assert new_guide.result(20).succeeded
        finally:
            new_guide.stop()


def test_literal_instructions_and_each_submission(project):
    site, root = project
    with runtime(site) as owner:
        seen = set()
        for literal, fresh in [('Guide 1', False), ('Guide 2', False), (None, True), (None, True)]:
            subject = pair('Draft A', 'Draft B', str(root), literal=literal, fresh=fresh)
            run = owner.submit(subject, name='review', reproducibility=DISABLED)
            try:
                opened = pending(run, REVIEWS)
                ids = {item.request_id for item in opened.values()}
                assert len(ids) == 2 and ids.isdisjoint(seen)
                seen.update(ids)
                for name, item in opened.items():
                    declaration = json.loads((item.workspace / 'request.json').read_text())
                    if literal is not None:
                        assert declaration['config']['guide'] == literal
                    publish(item, name)
                assert run.result(20).succeeded
                if literal is not None:
                    again = completed(owner.submit(subject, name='literal-reuse', reproducibility=DISABLED))
                    assert all(again[name].reused for name in REVIEWS)
            finally:
                run.stop()


@pytest.mark.parametrize('stop_on_failure', [False, True])
def test_scoped_stop_keeps_other_review_and_join_unavailable(project, stop_on_failure):
    site, root = project
    with runtime(site) as owner:
        run = owner.submit(pair('Draft A', 'Draft B', str(root)), name='scoped-stop',
                           reproducibility=DISABLED, stop_on_failure=stop_on_failure)
        try:
            opened = pending(run, REVIEWS)
            run.stop_wait('review-b', reason='review no longer needed')
            publish(opened['review-a'], 'recommend rejection')
            result = run.wait(20)
            assert calls(root, 'a') == 1
            assert calls(root, 'b') == calls(root, 'compare') == 0
            assert result.outputs['a'].path.read_text() == 'recommend rejection'
            with pytest.raises(OutputUnavailable):
                _ = result.outputs['comparison'].value
            assert result['summary-b'].outcome == result['compare'].outcome == 'blocked'
            saved = RunHistory(site.runs_dir).invocation(result.run_id, 'review-b')
            assert 'review no longer needed' in str(saved)
            assert request(site, opened['review-b'].request_id).status == 'pending'
        finally:
            run.stop()
