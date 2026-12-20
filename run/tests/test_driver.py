"""Running a whole plan: order, reuse, value threading, and stopping."""

import sys

import pytest

from hedloom_exec.transport import InProcessTransport
from _controller_support import run_bound_plan as run_plan


def point(key, setting):
    return {
        "id": f"invoke:{key}",
        "authored_key": key,
        "policy": {"name": "local", "options": {}},
        "operation": {"name": "estimate", "version": "1"},
        "config": [{"name": "t", "value": setting}],
        "inputs": [],
    }


def summary(members):
    return {
        "id": "invoke:summary",
        "authored_key": "summary",
        "policy": {"name": "local", "options": {}},
        "operation": {"name": "summarize", "version": "1"},
        "config": [],
        "inputs": [
            {
                "cardinality": "collection",
                "name": "measurements",
                "references": [
                    {
                        "type": "output",
                        "invocation_id": f"invoke:{member}",
                        "output_name": "metrics",
                    }
                    for member in members
                ],
            }
        ],
    }


def document(settings=(8, 32), stragglers=()):
    """``stragglers`` are points nothing summarises, so nothing depends on them.

    They are what tells "this run stopped" apart from "this dependent could not
    run": a failure always blocks whatever named its result, and only
    ``stop_on_failure`` decides whether unrelated work goes ahead.
    """

    keys = ["coarse", "medium"]
    return {
        "schema_version": 5,
        "sources": [],
        "operations": [
            {
                "implementation": {"kind": "python"}, "identity": {"name": "estimate", "version": "1"},
                "outputs": [{"name": "metrics"}],
            },
            {
                "implementation": {"kind": "python"}, "identity": {"name": "summarize", "version": "1"},
                "outputs": [{"name": "summary"}],
            },
        ],
        "invocations": [
            point(key, value) for key, value in zip(keys, settings)
        ] + [summary(keys)] + [
            point(key, value) for key, value in stragglers
        ],
    }


def transport(runs=None, failing=None):
    def estimate(*, t, **kwargs):
        if runs is not None:
            runs.append(t)
        if failing is not None and t == failing:
            raise ValueError("did not converge")
        return {"metrics": 60.0 - 0.05 * t}

    def summarize(*, measurements=None, **kwargs):
        return {"summary": {"worst": min(measurements), "count": len(measurements)}}

    return InProcessTransport({"estimate": estimate, "summarize": summarize})


def test_a_plan_runs_in_dependency_order(tmp_path):
    report = run_plan(
        document(), transport(), records_dir=str(tmp_path)
    )

    assert report.succeeded
    assert [item.authored_key for item in report.outcomes] == ["coarse", "medium", "summary"]


def test_outputs_are_threaded_into_the_inputs_that_reference_them(tmp_path):
    report = run_plan(document(), transport(), records_dir=str(tmp_path))
    final = report.outcomes[-1]

    assert final.value["summary"]["count"] == 2
    assert final.value["summary"]["worst"] == pytest.approx(60.0 - 0.05 * 32)


def test_a_second_run_reuses_everything(tmp_path):
    runs = []
    shared = transport(runs)
    run_plan(document(), shared, records_dir=str(tmp_path))
    second = run_plan(document(), shared, records_dir=str(tmp_path))

    assert len(second.reused) == 3
    assert second.ran == ()


def test_editing_one_input_reruns_it_and_its_dependents_only(tmp_path):
    runs = []
    shared = transport(runs)
    run_plan(document(), shared, records_dir=str(tmp_path))
    report = run_plan(
        document((8, 128)), shared, records_dir=str(tmp_path)
    )

    reran = {item.authored_key for item in report.ran}
    reused = {item.authored_key for item in report.reused}
    assert reran == {"medium", "summary"}
    assert reused == {"coarse"}


def test_a_failure_blocks_its_successors_rather_than_running_them(tmp_path):
    report = run_plan(
        document(), transport(failing=32), records_dir=str(tmp_path)
    )

    assert not report.succeeded
    by_key = {item.authored_key: item for item in report.outcomes}
    assert by_key["coarse"].outcome == "succeeded"
    assert by_key["medium"].outcome == "failed"
    assert by_key["summary"].outcome == "blocked"
    assert report.blocked


def test_continuing_past_a_failure_still_refuses_to_run_its_dependents(tmp_path):
    """`stop_on_failure=False` continues; it does not run work with no inputs.

    This once ran `summary` against a result that did not exist, spending an
    attempt and publishing a failure that blamed `summarize` for an absent
    upstream artifact. The graph kernel always refused that, and a study has to
    mean the same thing under either kernel.
    """

    report = run_plan(
        document(stragglers=(("late", 8),)),
        transport(failing=32),

        records_dir=str(tmp_path),
        stop_on_failure=False,
    )

    by_key = {item.authored_key: item for item in report.outcomes}
    assert by_key["medium"].outcome == "failed"
    # Nothing depends on this one, so continuing means it runs.
    assert by_key["late"].outcome == "succeeded"
    # This one named the failure as an input, so it cannot run at all.
    assert by_key["summary"].outcome == "blocked"
    assert by_key["summary"].error is None


def test_stopping_also_holds_back_work_that_had_nothing_to_do_with_it(tmp_path):
    """The other half of the same scope: the default stops the whole run."""

    report = run_plan(
        document(stragglers=(("late", 8),)),
        transport(failing=32),

        records_dir=str(tmp_path),
    )

    by_key = {item.authored_key: item for item in report.outcomes}
    assert by_key["medium"].outcome == "failed"
    assert by_key["late"].outcome == "blocked"
    assert by_key["summary"].outcome == "blocked"


def test_progress_is_reportable_while_the_run_proceeds(tmp_path):
    seen = []
    run_plan(
        document(),
        transport(),

        records_dir=str(tmp_path),
        on_event=seen.append,
    )
    assert [item.authored_key for item in seen] == ["coarse", "medium", "summary"]


def test_the_report_summarises_what_happened(tmp_path):
    report = run_plan(document(), transport(), records_dir=str(tmp_path))
    text = report.summary()
    assert "coarse" in text and "succeeded" in text


def test_a_failed_point_is_retried_on_the_next_run(tmp_path):
    """Failures are not cached, so a fixed environment reruns them."""

    first = run_plan(
        document(), transport(failing=32), records_dir=str(tmp_path)
    )
    assert not first.succeeded

    second = run_plan(document(), transport(), records_dir=str(tmp_path))
    assert second.succeeded
    by_key = {item.authored_key: item for item in second.outcomes}
    assert by_key["coarse"].reused, "the point that worked must not rerun"
    assert by_key["medium"].ran


def test_async_execution_honours_cancelled_entry_gate(tmp_path):
    runs = []
    handles = []
    def cancel_before_admission(identifier, handle, inputs):
        handles.append(handle)
        assert handle.cancel_before_start()
    report = run_plan(document(), transport(runs), records_dir=str(tmp_path / 'records'),
        on_execution=cancel_before_admission)
    assert not runs
    assert len(report.blocked) == len(report.outcomes) == 3
    assert all(row.record is None and row.try_number is None for row in report.outcomes)
    assert all(handle.state() == 'cancelled' for handle in handles)
    assert not list((tmp_path / 'records').glob('hedloom-*.jsonl'))
