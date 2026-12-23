"""Bounded feasibility probe, not a public Study Composition implementation.

Reuse the unchanged grid_refinement study's authoring function via existing
Flow machinery. The __wrapped__ access is research wiring. It does not preserve
an arbitrary child's planning defaults and is not an operator-facing API.
From ASS: .venv/bin/python hedloom/design/probes/static_study_composition.py
"""

import json
from pathlib import Path
import sys
import tempfile

HEDLOOM = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(HEDLOOM))
for source in (HEDLOOM / "src", *(HEDLOOM / unit / "src" for unit in ("flow", "exec", "run"))):
    sys.path.insert(0, str(source))

from examples.grid_refinement import grid_refinement
from hedloom import (Site, artifact, flow, local, named_policy, operation,
                     returned, runtime, study)
from hedloom.addresses import invocation_addresses, display_address


# A feasibility adapter over the original, unchanged @study authoring function.
child_recipe = flow(grid_refinement.build.__wrapped__, name="research.grid-child")


@operation(name="research.combine-grid-verdicts",
           inputs={"left": artifact("refinement-verdict"), "right": artifact("refinement-verdict")},
           outputs={"report": returned(kind="composition-report")})
def combine(left, right):
    return {"report": {"equal": left == right,
                       "left_error_pct": left["worst_error_pct"],
                       "right_error_pct": right["worst_error_pct"]}}


@study(name="research-composed-grid", default_policy=local())
def parent():
    left = child_recipe.named("left")()
    right = child_recipe.named("right")()
    report = combine.named("report")(left["verdict"], right["verdict"])
    return {"report": report.report, "left": left["verdict"], "right": right["verdict"]}


@study(name="research-policy-probe", default_policy=named_policy("parent-other")())
def different_parent_policy():
    return child_recipe.named("child")()


def main():
    standalone = grid_refinement()
    composed = parent()
    assert len(standalone.document["invocations"]) == 10
    assert len(composed.document["invocations"]) == 21
    assert len(composed.implementations) == 5
    addresses = [display_address(parts) for parts in invocation_addresses(composed.document).values()]
    assert any(address.startswith("left/") for address in addresses)
    assert any(address.startswith("right/") for address in addresses)
    # Demonstrate why a public API cannot merely expose this adapter unchanged.
    original_policy = {item["policy"]["name"] for item in standalone.document["invocations"]}
    adapted_policy = {item["policy"]["name"] for item in different_parent_policy().document["invocations"]}
    assert original_policy == {"local"} and adapted_policy == {"parent-other"}
    with tempfile.TemporaryDirectory(prefix="hedloom-static-composition-") as directory:
        root = Path(directory)
        site = Site(records_dir=str(root / "records"), runs_dir=str(root / "runs"),
                    work_dir=str(root / "work"), placements={"local": 1})
        with runtime(site) as live:
            first = live.submit(standalone, name="standalone").result(30)
            joined = live.submit(composed, name="parent").result(30)
            repeated = live.submit(composed, name="parent-repeat").result(30)
        baseline = {(item.record, item.try_number) for item in first.report.outcomes}
        children = [item for item in joined.report.outcomes if item.operation != "research.combine-grid-verdicts"]
        assert len(children) == 20 and all(item.reused for item in children)
        assert {(item.record, item.try_number) for item in children} == baseline
        assert all(item.reused for item in repeated.report.outcomes)
        assert joined.outputs["left"].value == joined.outputs["right"].value == first.outputs["verdict"].value
        assert joined.outputs["report"].value["equal"]
        cold_site = Site(records_dir=str(root / "cold-records"), runs_dir=str(root / "cold-runs"),
                         work_dir=str(root / "cold-work"), placements={"local": 1})
        with runtime(cold_site) as live:
            cold = live.submit(composed, name="cold-parent").result(30)
        assert len(cold.report.outcomes) == 21
        assert cold.outputs["report"].value["equal"]
        assert cold.outputs["left"].value == first.outputs["verdict"].value
        print(json.dumps({"standalone_invocations": 10, "parent_invocations": 21,
                          "child_invocations_reused": 20, "parent_repeat_reused": 21,
                          "same_selected_child_records_and_tries": True,
                          "capacity": 1, "parent_exports": sorted(joined.outputs),
                          "cold_parent_completed": True,
                          "naive_adapter_changes_child_default_policy": True}, indent=2))


if __name__ == "__main__":
    main()
