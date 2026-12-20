"""Ordinary retention rules apply to the exact input revision of a review."""

import json
from pathlib import Path

from hedloom import RunHistory, Site, address, input_artifact, request, runtime, study
from hedloom.revisions import revision_projection
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.pins import pin
from hedloom_exec.prune import RetentionPolicy, RetentionRule, survey
from test_delegated_walkthrough import DISABLED, GUIDE, pending, prepare, publish, review, until


@study
def single_review():
    draft = prepare.named('prepare')(text='Exact draft').draft
    guide = input_artifact(address('project', 'review.md'), artifact=GUIDE)
    return review.named('review')(draft=draft, guide=guide).report


def site_at(root):
    (root / 'review.md').write_text('Guide')
    return Site(records_dir=str(root / 'records'), work_dir=str(root / 'work'),
                runs_dir=str(root / 'runs'), address_spaces={'project': str(root)},
                placements={'local': 1}, threads=1)


def open_offline(site):
    with runtime(site) as owner:
        run = owner.submit(single_review(), name='offline', reproducibility=DISABLED)
        try:
            ref = pending(run, {'review'})['review']
        finally:
            run.stop()
            stopped = run.wait(20)
    producer = RunHistory(site.runs_dir).invocation(stopped.run_id, 'prepare')
    return ref, stopped.run_id, producer


def prune_successes(site, *, exclude=frozenset()):
    policy = RetentionPolicy((RetentionRule('successes', outcome=('succeeded',)),), floor='0s')
    return survey(site.records_dir, policy, work_dir=site.work_dir, exclude=exclude)


def draft_link(ref):
    declaration = json.loads((ref.workspace / 'request.json').read_text())
    return ref.workspace / declaration['inputs']['draft']['path']


def test_pruning_offline_producer_leaves_pending_input_dangling(tmp_path):
    site = site_at(tmp_path)
    ref, stopped_id, producer = open_offline(site)
    link = draft_link(ref)
    target = link.resolve(strict=True)
    assert link.is_symlink() and target.read_text() == 'Exact draft'
    assert not AttemptJournal(site.records_dir, producer.record).fold().pins

    found = prune_successes(site)
    assert {(item.identity, item.try_number) for item in found.candidates} == {(producer.record, producer.try_number)}
    assert any(item.identity == ref.record and item.reason == 'non-terminal' for item in found.skipped)
    found.apply(actor='test')
    assert ref.workspace.is_dir() and link.is_symlink() and not target.exists()
    publish(ref, 'Offline report')
    observed = request(site, ref.request_id)
    assert observed.status == 'pending' and "input 'draft'" in observed.diagnostic

    # Rebuilding an equal-content producer cannot silently relink the original review.
    with runtime(site) as owner:
        run = owner.submit(single_review(), name='retry', reproducibility=DISABLED)
        try:
            attached = pending(run, {'review'})['review']
            assert attached.request_id == ref.request_id
            until(lambda: bool(run.snapshot().pending_requests['review'].diagnostic))
            assert "input 'draft'" in run.snapshot().pending_requests['review'].diagnostic
            assert not run.done()
            assert link.resolve() == target and not link.exists()
        finally:
            run.stop()
            run.wait(20)
    assert request(site, ref.request_id).status == 'pending'
    history = RunHistory(site.runs_dir)
    assert history.invocation(stopped_id, 'prepare').workspace_status == 'reclaimed'
    assert any("input 'draft' missing" in issue for issue in history.invocation(stopped_id, 'review').diagnostics)


def test_pinned_offline_producer_keeps_link_and_allows_acceptance(tmp_path):
    site = site_at(tmp_path)
    ref, _, producer = open_offline(site)

    def revisions():
        return revision_projection(site.runs_dir, site.records_dir, site.work_dir, 1)

    pending_revision = revisions()
    assert (ref.record, ref.try_number) in pending_revision.protected
    assert (ref.record, ref.try_number) not in pending_revision.covered
    pin(AttemptJournal(site.records_dir, producer.record), try_number=producer.try_number,
        work_dir=site.work_dir, reason='retain exact reviewed revision', freeze=False)
    found = prune_successes(site)
    assert not found.candidates
    assert any(item.identity == producer.record and item.reason == 'pinned' for item in found.skipped)
    found.apply(actor='test')
    assert draft_link(ref).read_text() == 'Exact draft'
    publish(ref, 'Report after pin')
    with runtime(site) as owner:
        run = owner.submit(single_review(), name='retry', reproducibility=DISABLED)
        try:
            result = run.result(20)
        finally:
            run.stop()
    assert result.outputs['output'].path.read_text() == 'Report after pin'
    assert request(site, ref.request_id).status == 'resolved'
    assert (ref.record, ref.try_number) in revisions().covered


def test_prune_producer_after_commit_preserves_report_and_history(tmp_path):
    site = site_at(tmp_path)
    ref, _, producer = open_offline(site)
    publish(ref, 'Accepted report')
    with runtime(site) as owner:
        run = owner.submit(single_review(), name='accept', reproducibility=DISABLED)
        try:
            accepted = run.result(20)
        finally:
            run.stop()
    report = accepted.outputs['output'].path
    found = prune_successes(site, exclude=frozenset({(ref.record, ref.try_number)}))
    assert {(item.identity, item.try_number) for item in found.candidates} == {(producer.record, producer.try_number)}
    found.apply(actor='test')
    assert draft_link(ref).is_symlink() and not draft_link(ref).exists()
    assert report.read_text() == 'Accepted report'
    assert request(site, ref.request_id).status == 'resolved'

    history = RunHistory(site.runs_dir)
    assert history.invocation(accepted.run_id, 'prepare').workspace_status == 'reclaimed'
    row = history.invocation(accepted.run_id, 'review')
    assert row.run_reported_outcome == 'succeeded' and row.request_id == ref.request_id
    assert any("input 'draft' missing" in issue for issue in row.diagnostics)
    assert history.outputs(accepted.run_id)['output']['accessible']
    assert Path(history.outputs(accepted.run_id)['output']['value']).read_text() == 'Accepted report'

    with runtime(site) as owner:
        run = owner.submit(single_review(), name='reuse', reproducibility=DISABLED)
        try:
            reused = run.result(20)
        finally:
            run.stop()
    assert reused['review'].reused
    assert reused.outputs['output'].path == report
