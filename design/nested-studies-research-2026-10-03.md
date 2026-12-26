# Nested studies after the async replacement

**Status:** research with a runnable caller-side probe; recommendations are
proposals, not adopted runtime contracts. Written 2026-10-03 at the user's
request to advance the September research after nested submission was retired.
Baseline: Hedloom `600341d90b44812d293702efdac333b4e9a52032`, ASS
`f4075f649643a1e040595299140d24159ac08a03`.

The useful concept survives: an inquiry can produce observations from which
another complete study is authored. The old implementation put this coordination
inside an operation and held a worker while waiting. Current caller staging
removes that cost, and the async Runtime already supplies shared admission and
compatible live execution sharing. The missing capability is primarily an
inspectable, owned composition of studies, including the decisions between them.
Restoring the old worker-held mechanism would solve the wrong problem.

## What exists now

`studies/ota_pvt_clean_nested.py::run_stages` does this:

```text
discovery Run -> jobs value -> caller authors corner Study
corner Run   -> evaluation and outcomes -> caller authors report Study
report Run   -> corner Plan artifact, report and verdict
```

Every Plan is static before submission. All three use the same Runtime, so
capacity one suffices. Per-corner records, reuse, placement and outcomes survive.
The filename is historical: there is no parent Run containing child Runs.
`examples/nested_studies.py` exercises simpler caller staging. Runtime.submit
refuses submission from an executing body with RuntimeError; the historical
proposal's named `NestedSubmissionUnsupported` exception was not shipped.

Source evidence: [caller](../../studies/ota_pvt_clean_nested.py),
[Runtime](../src/hedloom/runtime.py), [history](../src/hedloom/history.py),
[controller](../run/src/hedloom_run/controller.py),
[exports](../src/hedloom/study.py), and
[current artifact identity](../docs/guide/runtime-artifacts.md).
The [pre-async reference](nested-studies-historical-reference-2026-10-02.md)
preserves the retired mechanism and its bounded working evidence.

Three different needs deserve separate treatment:

| Need | Current answer | Remaining question |
| --- | --- | --- |
| Reusable static sub-study | Compose calls with `@flow`; the Plan expands them during authoring | Whether a separately authored Study needs a convenient import/composition surface; no worker nesting is required |
| Fresh acquisition with unchanged downstream reuse | `each_submission` acquisition with content/declared output identity inside one static Plan | Author still owns freshness and borrowed-path stability |
| Runtime-derived fan-out, recursion or heterogeneous children | Caller reads completed exports and authors more Studies | Record and own the composition; identify decisions; compose output/failure/stop behavior |

The first two are not evidence that a dynamic hierarchy is needed. The OTA
caller demonstrates the third in the limited form of fan-out. Adaptive refinement
below supplies an additional synthetic case, not proof of daily engineering demand.

## Reassessing the September constructs

The [September map](../todo/nested-studies-as-a-tree-2026-09-05.md) stays dated.
Its C1–C9 list is useful, but its implementation inventory is stale:

| Construct | October state |
| --- | --- |
| C1: author on submit host | Maintained consumers already do this. Automatic expansion is absent. |
| C2: child Plan digest identifies subtree | Unsound as stated; see the executable counterexample below. |
| C3: one frontier and one budget | One Runtime already arbitrates all its submitted Runs. No second hierarchical scheduler is needed for this property. Independent Runtimes retain independent budgets. |
| C4: declared family, unknown extent | Absent. A future composition declaration could identify possible child families and export contracts. Family name alone would not validate semantics. |
| C5: subtree fulfils parent outputs | Named study exports already exist; last-invocation `.value` was removed. Deferred-output binding and composed settlement remain absent. |
| C6: realised tree is data | Per-Run Plans/history exist; no native derivation edges or composition record. The OTA report preserves its corner Plan and supplied outcomes, without a typed causal link to the discovery Run. |
| C7: map/loop primitives | Still an alternative, not implemented. Separate its authoring syntax from its execution mechanism. |
| C8: bounds | Placement bounds already apply across Runs. Depth, expansion count and overall campaign spend are different policies, still absent. |
| C9: failure | Individual Runs already block dependents and support independent branches. Child-to-composition failure, explicit recovery and final exports remain open. |

Compatible live computations now coalesce within one Runtime; each consumer
retains its exact record/try and can withdraw independently. This answers part
of the September shared-request follow-up. Cross-Runtime joining and recovery
after owner death remain unsupported. Equal computation identity does not mean
equal consumer occurrence, equal placement compatibility or a shared workflow.

## Literature: checked corrections and useful mechanisms

The earlier prior-art list explicitly said it came from memory. The following
claims were checked against primary sources on 2026-10-03; the rest of that
survey is not newly verified by this note.

*Build Systems à la Carte: Theory and Practice* separates **scheduler** (order)
from **rebuilder** (whether work must be redone). Applicative/monadic dependencies
are a further expressiveness distinction. Its restarting scheduler aborts a task
on an unavailable dependency and later reruns it; suspension can use
continuations rather than blocked threads. See §§3.7, 4–6 in the
[expanded paper](https://simon.peytonjones.org/assets/pdfs/build-systems-jfp.pdf).

**Application to Hedloom (inference):** static Plans have applicative dependency
shape even when selected artifact identities become available late. Caller
composition can discover later dependencies from results. Host location alone
does not classify it as restarting: finishing A and authoring B does not abort
or retry A. A future host-side continuation could suspend logical coordination
without suspending an execution slot. Keep scheduling separate from Exec reuse.

[Parsl join apps](https://parsl.readthedocs.io/en/stable/userguide/apps/joins.html)
return Futures; after their Python code finishes, they wait for those Futures
without occupying a worker. Its documentation also explains why repeated
blocking waits in the caller can serialize independent branches. **Transfer:**
give composition a result that settles with child exports, and let independent
branches advance without a global round barrier. This does not require copying
Parsl Futures into our durable format.

[AiiDA WorkChains](https://aiida.readthedocs.io/projects/aiida-core/en/stable/topics/workflows/usage.html)
submit children, return control through `ToContext`, then inspect their terminal
nodes in a later step. Its
[provenance model](https://aiida.readthedocs.io/projects/aiida-core/en/stable/topics/provenance/concepts.html)
separates data production from workflow call/return relationships.
**Transfer:** record why a child was requested separately from which execution
produced the data it selected. Do not treat its entire provenance graph as a
content-addressed DAG: logical provenance can contain cycles. Also,
[AiiDA caching](https://aiida.readthedocs.io/projects/aiida-core/en/stable/topics/provenance/caching.html)
uses hashes for calculations but does not cache workflow nodes. That supports
keeping composition history distinct from calculation reuse; it does not
establish the September claim that whole-subtree reuse would be unique to Hedloom.

## Runnable experiment: genuine adaptive depth with today's API

[`probes/nested_studies_current.py`](probes/nested_studies_current.py) integrates
`exp(-x)` on [0, 1], whose exact integral is `1 - exp(-1)`. Each cell operation
computes coarse/fine trapezoids, a Richardson-corrected estimate and an error
estimate. The caller accepts a cell or authors its two children according to
the observed error and a width-weighted tolerance. Each frontier is a complete
ordinary Study; decisions never enter the readiness kernel. Tolerance stays
out of numerical-operation config because it changes the decision, not the
cell's computation.

Run from ASS without new dependencies:

```console
.venv/bin/python hedloom/design/probes/nested_studies_current.py
```

To retain Plans, histories and experimental lineage, use `--output-dir` with a
**new** directory. The default uses and removes an isolated temporary store.
The checked invocation used `/tmp/hedloom-nested-research-20261003`.

| Campaign | Tolerance | Rounds | Final leaves | Executed | Reused | Actual absolute error |
| --- | --- | --- | --- | --- | --- | --- |
| First | 1e-3 | 4 | 5 | 9 | 0 | 5.75e-7 |
| Repeat | 1e-3 | 4 | 5 | 0 | 9 | 5.75e-7 |
| Tighter | 1e-4 | 5 | 16 | 22 | 9 | 3.35e-9 |
| Restore | 1e-3 | 4 | 5 | 0 | 9 | 5.75e-7 |

Observed under Python 3.11.16, Dask/distributed 2026.7.1, one local placement
slot. Assertions check the analytic result, unchanged record/try selection,
partial reuse under tighter tolerance, complete derivation child links, and
explicit refusal when the depth budget is exhausted. The estimator is not a
general rigorous error bound. The depth/node bounds are experiment policies,
not new Runtime limits. Rounds deliberately impose a barrier; the experiment
does not measure throughput or independent branch overlap.

The caller writes an experimental `evidence.json` containing actual Run IDs,
export names, selected records/tries, decisions, child paths, policy and a
source-file hash. This makes the missing composition record tangible. It is
written after successful execution, has no crash recovery, and its file hash
does not capture every imported dependency. It is not a proposed durable schema.
Campaign decisions are re-evaluated on rerun; computation reuse avoids repeating
the cell work. This is **recomputation with reuse**, not resuming a persisted
controller after a crash.

Five existing focused checks also passed: caller-staging reuse and fresh-script
execution, one-slot dependency/reuse behavior, shared-consumer withdrawal, and
the operation-context nesting guard. The first test invocation from the ASS
root failed collection because `examples` was absent from the import path;
running from Hedloom with `PYTHONPATH=.:src:flow/src:exec/src:run/src` passed
all five in 3.22 seconds using the ASS interpreter. No farm jobs were submitted.
The composed documentation build succeeded without Sphinx warnings after keeping
the unpublished research reference as a checkout path. Local research links,
Python syntax and Git whitespace checks passed.

### Counterexample to raw Plan-digest subtree identity

The same probe submits the *same Study object* while a declared text source
changes A → B → A. Its canonical JSON Plan digest stays equal. The selected
records differ between A and B, then A's original record/try is reused.

Why: Plan sources contain locators and contracts; the Site supplies content
fingerprints during preparation. A declaration digest omits those observations.
Fresh operations can also execute again under an identical Plan. External
bindings and selected identities matter beyond the raw declaration.

Keep four meanings separate:

| Identity | What equality can establish |
| --- | --- |
| Declaration digest | Same authored Plan document |
| Computation identity | Exec's declared computation under finalized inputs |
| Run/composition occurrence | This consumer requested and observed this work |
| Decision identity and trace | This policy, with these observations, selected these children |

**Recommendation:** preserve operation-level reuse. Do not add subtree-cache
lookup now. Any future composition reuse needs identified decisions and complete
dependency evidence, fresh-execution obligations, available exported payloads
and consumer-specific provenance. Replaying a saved shape also differs from
reproducing its input bytes or verifying that its original decisions remain valid.

## What is missing, in order of usefulness

1. **Causal composition evidence.** A stable composition occurrence, identified
   decision policy and config, exact observed Run/export/record/try references,
   authored child declaration, and reason for accept/split/stop. Prefixing child
   names is presentation, not this relationship. Passing an exported `.value`
   into child config preserves the value but loses a typed upstream connection.
2. **Composed exports and settlement.** A composition forwards named child
   exports and records their producer references; it succeeds only when the
   required outputs exist. A parent computation must not finish with a child
   handle pretending to be the child's value. Failure-as-data should be explicit.
3. **Ownership across stages.** One stop first closes expansion, then withdraws
   owned child consumers through existing Run controls. Shared work must survive
   other consumers' withdrawal. Closing expansion and registering children need
   one ordering authority, or a late child can escape a stop. Priority inheritance
   and overrides need definition; current child Runs are independently prioritized.
4. **Progress without round barriers.** Continue a ready branch while another
   waits; retain one Runtime's admission, not a scheduler per parent. Authoring
   should run away from the controller loop; costly decision work belongs in
   ordinary recorded operations. Track unbounded retained expansion data separately
   from bounded entered execution.
5. **Optional continuation/replay.** First define whether restart repeats
   decisions using selected old observations, pins a realised shape, or observes
   fresh inputs. Do not call all three resume. Checkpoint only if operator use
   requires surviving caller death; no daemon or database is justified yet.

## Compare mechanisms before adopting an API

| Direction | What it buys | Cost or limit | Assessment |
| --- | --- | --- | --- |
| Keep handwritten caller stages | Everything the numerical probe uses | Repeated lineage, export and stop wiring; careless blocking can serialize independent branches | Good baseline and adequate for occasional fixed staging |
| Explicit composition above static Runs | Shared reusable stages, decision evidence, scoped ownership and forwarded exports | New composition receipt/record and identified continuation contract | Best next hypothesis; reuse the existing Runtime |
| `map` / `while` in a composition declaration | Inspectable child template, condition and spend policy | Less general than arbitrary heterogeneous authoring; still needs realised children, decisions and settlement | Cost a uniform-map slice first; can lower to the same composition mechanism |
| Expand/replace nodes inside Plan IR | Downstream authored handles can bind directly to dynamic child exports | Revises Flow validation, readiness, deferred binding and inspectability together | Defer until caller composition demonstrably cannot serve authoring needs |
| Restore blocking submission or donate slots | Reuses historical mechanism | Reintroduces held-parent/resource reasoning and serialization constraints | No advantage established over host coordination |

A declared loop shows a procedure before execution; it does not enumerate the
realised actions. C7 therefore preserves **template inspection**, not an unchanged
guarantee that an ordinary static Plan lists every eventual invocation. Write
that distinction into any adopted contract rather than declaring no weakening.

The boundary to challenge is the blanket exclusion of result-dependent control.
It serves a valuable need: ordinary Plans must predict their invocations and
bodies must not acquire scheduling authority. Caller-level adaptive composition
already contains result-dependent decisions at the inquiry level. Calling those
decisions “authoring” does not remove their need for identity and evidence.
**Proposed revision:** retain static Plan semantics, explicitly name a separate
composition capability with recorded transitions between Plans. This is a
proposal, not an amendment to current Flow/Run or AGENTS commitments.

## Concrete next slice

Prototype the **composition record and forwarded exports** around an existing
fan-out caller before adding dynamic Plan nodes. Use the adaptive probe to check
deeper derivation, and the OTA caller to check the domain need. Require child
families/output contracts, explicit policy inputs and exact selected observations.
Place the operator-facing composition in Hedloom, leave child authoring with
Flow, readiness/admission with Run, and reuse/claims with Exec. Durable records
are separate from computation workspaces; do not rewrite attempt layout as a tree.

The next acceptance experiment should demonstrate one-slot progress, overlapping
independent branches, shared child computation with distinct derivation paths,
one-parent withdrawal preserving another consumer, no child admission after
composition stop, failed-child settlement and explicit exhaustion of spend.
Capture a saved decision and show how changed policy affects descendants while
unchanged numerical work reuses. Only then choose ergonomic decorator/verb names.

If a uniform `map` satisfies actual use, stop there. Recursion and heterogeneous
children should earn their extra surface through a workload. The numerical probe
establishes feasibility and exposes evidence gaps; it does not settle whether a
new public composition API is worth maintaining.
