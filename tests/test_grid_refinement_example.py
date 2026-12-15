from __future__ import annotations

import math
import shutil
from pathlib import Path

import pytest

from hedloom import Site, runtime

from examples import grid_refinement


ROOT = Path(__file__).resolve().parents[1]

needs_awk = pytest.mark.skipif(
    shutil.which("awk") is None, reason="the example runs real awk"
)


def site_for(tmp_path: Path) -> Site:
    return Site(
        records_dir=str(tmp_path / "attempts"),
        work_dir=str(tmp_path / "work"),
        address_spaces={"repository-relative": str(ROOT / "examples")},
        runs_dir=str(tmp_path / "attempts") + "-history",
    )


@needs_awk
def test_the_integral_is_right_and_converges_at_second_order(tmp_path: Path) -> None:
    """The example's claim, checked against the closed form rather than itself.

    `grid_refinement.py` says the trapezoid error falls by sixteen for each
    refinement by four, and that the answer is analytic. Both are checkable
    without running anything twice, so a run that agrees with its own arithmetic
    but disagrees with calculus still fails here.
    """

    with runtime(site_for(tmp_path)) as live:
        run = live.submit(grid_refinement.grid_refinement(), name="test-run").wait()
    assert run.succeeded, run.summary()

    verdict = run.outputs["verdict"].value
    exact = math.exp(-0.0) - math.exp(-1.0)
    assert verdict["exact"] == pytest.approx(exact)

    estimates = verdict["estimates"]
    assert len(estimates) == len(grid_refinement.POINTS)

    # The trapezoid rule overestimates a convex integrand, and refining must
    # move each estimate towards the exact value rather than merely change it.
    errors = [abs(value - exact) for value in estimates]
    assert errors == sorted(errors, reverse=True), (
        f"refinement did not converge: {errors}"
    )

    # Second order: four times the steps, a sixteenth of the error. The example
    # calls a run that misses this a real defect rather than a loose tolerance,
    # so the band here is narrow on purpose.
    assert verdict["order_ratios"] == [pytest.approx(16.0, rel=0.05)] * len(
        verdict["order_ratios"]
    )
    assert len(verdict["order_ratios"]) == len(grid_refinement.POINTS) - 1


@needs_awk
def test_a_second_submission_recomputes_nothing(tmp_path: Path) -> None:
    """Content-addressed reuse, measured from the report rather than the clock."""

    site = site_for(tmp_path)
    subject = grid_refinement.grid_refinement()

    with runtime(site) as live:
        first = live.submit(subject, name="test-run").wait()
    assert first.succeeded, first.summary()
    assert not first.report.reused, "nothing can be reused on a first run"

    with runtime(site) as live:
        second = live.submit(subject, name="test-run").wait()
    assert second.succeeded, second.summary()
    assert len(second.report.reused) == len(second.report.outcomes)
    assert second.outputs["verdict"].value == first.outputs["verdict"].value

    for point in grid_refinement.POINTS:
        key = f"{point['key']}:write_grid"
        fresh, reused = first[key], second[key]
        assert fresh.record and fresh.record == reused.record
        assert fresh.try_number == reused.try_number == 0
        path = Path(fresh.artifacts["grid"]["address"])
        assert path.is_relative_to(tmp_path / "work")
        assert path.name == "grid.txt"
        assert path.is_file()
        assert reused.artifacts["grid"]["address"] == str(path)
