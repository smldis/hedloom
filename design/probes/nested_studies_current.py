"""Research probe: adaptive caller staging and a Plan-digest counterexample.

From ASS: .venv/bin/python hedloom/design/probes/nested_studies_current.py
Uses current public APIs, one local slot and an isolated temporary store.
No hierarchy API or restart recovery is implemented. Evidence is ordinary JSON;
the caller's lineage manifest is experimental, outside Hedloom history.
"""

import argparse
from hashlib import sha256
import json
import math
from pathlib import Path
import sys
import tempfile

HEDLOOM = Path(__file__).resolve().parents[2]
for source in (HEDLOOM / "src", *(HEDLOOM / unit / "src" for unit in ("flow", "exec", "run"))):
    sys.path.insert(0, str(source))

from hedloom import (Site, address, artifact, input_artifact, local, operation,
                     parameter, returned, runtime, study)


@operation(config={"left": parameter(float), "right": parameter(float)},
           outputs={"cell": returned(kind="quadrature-cell")})
def assess(*, left, right):
    """Estimate integral and error independently of the campaign tolerance."""
    middle = (left + right) / 2
    coarse = (right - left) * (math.exp(-left) + math.exp(-right)) / 2
    fine = (right - left) * (math.exp(-left) + 2 * math.exp(-middle) + math.exp(-right)) / 4
    return {"cell": {"left": left, "right": right,
                     "estimate": fine + (fine - coarse) / 3,
                     "error_estimate": abs(fine - coarse) / 3}}


@study(name="adaptive-frontier", default_policy=local())
def frontier(cells):
    return {path: assess.named(path)(left=left, right=right).cell
            for path, left, right in cells}


@operation(inputs={"source": artifact("text")}, outputs={"text": returned()})
def read_text(source):
    return {"text": Path(source).read_text()}


@study(name="same-plan-changing-source", default_policy=local())
def source_study():
    source = input_artifact(address("probe", "input.txt"), artifact=artifact("text"))
    return {"text": read_text.named("read")(source).text}


def document_digest(subject):
    return sha256(json.dumps(subject.document, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def adaptive(live, label, tolerance, *, max_depth=8, max_cells=1023):
    """Explicit caller policy: each frontier Plan is fixed before submission."""
    pending = [("root", 0.0, 1.0)]
    rows, stages, leaves = [], [], []
    depth = 0
    while pending:
        if depth > max_depth or len(rows) + len(pending) > max_cells:
            raise RuntimeError("refinement budget exhausted; no converged result")
        subject = frontier(pending)
        run = live.submit(subject, name=f"{label}-level-{depth}").result(30)
        stages.append({"run_id": run.run_id, "plan_digest": document_digest(subject)})
        next_cells = []
        for path, left, right in pending:
            output = run.outputs[path]
            cell = output.value
            split = cell["error_estimate"] > tolerance * (right - left)
            children = [path + "0", path + "1"] if split else []
            rows.append({"path": path, "parent": path[:-1] if path != "root" else None,
                         "run_id": run.run_id, "export": path, "cell": cell,
                         "record": output.outcome.record, "try": output.outcome.try_number,
                         "reused": output.outcome.reused, "decision": "split" if split else "accept",
                         "children": children})
            if split:
                middle = (left + right) / 2
                next_cells.extend([(children[0], left, middle), (children[1], middle, right)])
            else:
                leaves.append(cell)
        pending = next_cells
        depth += 1
    estimate = sum(cell["estimate"] for cell in leaves)
    error = abs(estimate - (1 - math.exp(-1)))
    # An analytic check for this integrand, not a general error-bound proof.
    assert error < tolerance
    return {"label": label, "policy": {"tolerance": tolerance, "max_depth": max_depth,
                                       "max_cells": max_cells},
            "stages": stages, "derivation": rows, "leaves": len(leaves),
            "estimate": estimate, "actual_error": error,
            "estimated_error": sum(cell["error_estimate"] for cell in leaves),
            "ran": sum(not row["reused"] for row in rows),
            "reused": sum(row["reused"] for row in rows)}


def probe(root):
    site = Site(records_dir=str(root / "records"), runs_dir=str(root / "runs"),
                work_dir=str(root / "work"), address_spaces={"probe": str(root)},
                placements={"local": 1})
    with runtime(site) as live:
        campaigns = [adaptive(live, label, tolerance) for label, tolerance in
                     (("first", 1e-3), ("repeat", 1e-3), ("tighter", 1e-4), ("restore", 1e-3))]
        assert campaigns[0]["ran"] > 0
        assert campaigns[1]["ran"] == campaigns[3]["ran"] == 0
        assert campaigns[2]["ran"] > 0 and campaigns[2]["reused"] > 0
        original = {row["path"]: (row["record"], row["try"]) for row in campaigns[0]["derivation"]}
        for campaign in campaigns[1:]:
            for row in campaign["derivation"]:
                if row["path"] in original:
                    assert (row["record"], row["try"]) == original[row["path"]]
        for campaign in campaigns:
            assert all(not row["children"] or all(child in {r["path"] for r in campaign["derivation"]}
                                                 for child in row["children"])
                       for row in campaign["derivation"])
        try:
            adaptive(live, "bounded", 1e-12, max_depth=0)
        except RuntimeError as error:
            assert "budget exhausted" in str(error)
        else:
            raise AssertionError("depth bound failed to refuse")
        subject = source_study()
        digest = document_digest(subject)
        sources = []
        for text in ("A", "B", "A"):
            (root / "input.txt").write_text(text)
            result = live.submit(subject, name="source-change").result(30)
            assert document_digest(subject) == digest
            assert result.outputs["text"].value == text
            sources.append({"text": text, "plan_digest": digest,
                            "record": result["read"].record, "try": result["read"].try_number,
                            "reused": result["read"].reused})
        assert sources[0]["record"] != sources[1]["record"]
        assert sources[0]["record"] == sources[2]["record"]
        assert [row["reused"] for row in sources] == [False, False, True]
    evidence = {"schema": "research-only-1", "controller_source_sha256": sha256(Path(__file__).read_bytes()).hexdigest(),
                "capacity": 1, "campaigns": campaigns, "source_counterexample": sources,
                "bound_refused": True}
    (root / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
    return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, help="New directory for retained run evidence")
    args = parser.parse_args()
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=False)
        evidence = probe(args.output_dir.resolve())
    else:
        with tempfile.TemporaryDirectory(prefix="hedloom-nested-research-") as directory:
            evidence = probe(Path(directory))
    print(json.dumps({"campaigns": [{key: campaign[key] for key in
                                     ("label", "leaves", "ran", "reused", "actual_error")}
                                    for campaign in evidence["campaigns"]],
                      "same_plan_different_records": True, "bound_refused": evidence["bound_refused"]}, indent=2))


if __name__ == "__main__":
    main()
