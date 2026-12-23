# Study Composition: a from-scratch architecture

**Status:** recommended design hypothesis, not an adopted rewrite or public API.
Written 2026-10-03 in response to the user's hypothetical: what would change if
Hedloom were rewritten to let a standalone scripted study become a child graph
with minimal inner refactoring? **Study Composition** is the proposed feature
name. It has not yet been accepted by the user.

This follows [the current-runtime research](nested-studies-research-2026-10-03.md)
and [the nestable-object alternatives](nested-computation-objects-2026-10-03.md).
The latter leaves several possible identities open. Here we choose a coherent
architecture to test, without treating today's class/package shapes as constraints.

## The author-visible contract

A study definition is a reusable graph function with explicit inputs and named
outputs. Calling it returns a **Study**: the same bound, composable graph value
whether used as the root of a submission or as a child of another study. There
is no root-only kind of study and no conversion from `@study` to `@flow` when
reusing it. The initial sketch called this value a StudyCall; user review asked
whether that added indirection. It should replace the current bound-Study
representation, not wrap Study in another mandatory object.

The script is an importable definition plus an optional launcher. The launcher
owns command-line arguments, Site, Runtime and display. The definition carries
the composition, not runtime resources. The script's location is not the child
API; its declared function and ports are.

Illustrative API only; these names/signatures are not currently implemented:

```python
# inner.py -- a self-contained reusable definition
@study(outputs={"metrics": METRICS})
def characterize(subject, points):
    measured = [measure(subject, point=p).metrics for p in points]
    return {"metrics": collect(measured).metrics}

if __name__ == "__main__":
    run_study(characterize(SUBJECT, POINTS), site=SITE, name="characterize")
```

```python
# outer.py -- reuse the same definition directly
from inner import characterize

@study(outputs={"report": REPORT})
def campaign(subject, points):
    child = characterize.named("baseline")(subject, points)
    return {"report": make_report(child.metrics).report}

run_study(campaign(SUBJECT, POINTS), site=SITE, name="campaign")
```

The child code is unchanged between standalone and composed execution. The
output declarations identify typed ports before expansion; their returned
mapping supplies the export wiring. Inputs distinguish configuration from
artifact/value dependencies. A parent can supply a literal, source reference
or earlier output through the same declared input contract. Optional input
defaults remain defaults; hardcoded undeclared reads are still dependencies
the author must expose.

## Replace the active-draft coupling with explicit call objects

Today StudyBuilder calls a planning function that opens a PlanDraft; a second
active draft is refused. Operation bodies are joined through a process-wide
definition registry. Those mechanisms are source-checked in
[`StudyBuilder`](../src/hedloom/__init__.py),
[`PlanDraft`](../flow/src/hedloom_flow/authoring.py), and
[`Study`](../src/hedloom/study.py). The previous read-only probe imported
grid_refinement safely, obtained ten invocations and four implementations, and
confirmed that calling its StudyBuilder within another study refuses nested
planning. These facts describe the current baseline, not the proposed API.

For the rewrite, leaf and composite calls are explicit immutable objects with
definition references, bound arguments and named port references. An expansion
context resolves scoped calls locally; it does not require one globally active
draft. Every call carries or explicitly resolves its exact definition binding.
Display names are not sufficient to select implementations. Importing/reloading
another definition cannot silently change an already captured call.

Use one semantic authoring model for leaves and composites. `@operation` names
a leaf implementation; `@study` names a composite implementation. A convenience
`@flow` may remain as an authoring helper, but it is not a separate executable
identity a child must be rewritten to satisfy.

## Avoid an extra layer for static composition

For the user's existing-script case, prefer ordinary graph composition. Calling
a static study builds a graph fragment with its input/output references and exact
implementation bindings. A parent joins that fragment to its own graph. Compile
the resulting graph into one validated execution Plan, retaining child scopes
as inspection/provenance metadata. Plan is the compiled/document view of this
graph, not another wrapper the author must manage around each Study.

The static child boundary is not an executable coordinator, another scheduler
or another attempt. Its status can be derived from required outputs and recorded
leaf outcomes. Leaf execution and reuse continue through one readiness path.
This meets the immediate reuse requirement without dynamic continuations or a
whole-study cache.

Thus the logical distinctions are definition, bound graph and execution receipt,
not a mandatory chain of StudyCall -> Study -> Plan -> child Runtime. Definition
and invocation distinguish reusable code from supplied arguments; the receipt
distinguishes the requested graph from what actually happened. Extra objects
need a responsibility beyond forwarding another object's fields.

Dynamic composition can justify an actual coordination node: its next graph
depends on observed results. That node represents new work, rather than an
adapter needed to make an ordinary static child fit the engine. Whole-composite
reuse is another independently optional capability.

## Preserve hierarchy in the IR; flatten only for execution when useful

The IR includes leaf calls, child regions and named exports. A static
composite expands to a child region before its work is dispatched. Its boundary
retains definition identity, input bindings and export mapping. The executor
can flatten ready leaf work internally without losing that boundary in evidence.

An occurrence tree answers which parent requested which child. Data dependencies
and shared computations form a different graph. Two paths may request the same
computation and select one execution, without merging their consumer history.
External sources, relative module resources and implementation origins stay
explicit across embedding; source-binding changes are validated and fingerprinted.
Parent scoping must not silently rebase child files against the caller's cwd.

Imported child placement declarations retain their meaning. The installation
binds requirements to Site resources, with explicit operator overrides. Being
nested does not confer parent policy precedence or silently alter execution
requirements. Filesystem containment and runtime composition are separate.

## One evaluator owns children; leaf executors own actual work

One Runtime owns dependency readiness, expansion registration and admission
across the composition. Composite calls are logical coordination, not tasks
occupying the execution placement used by their children. Definition expansion
and decision evaluation run on bounded submit-host lanes away from the admission
loop; expensive calculations remain leaf work.

Leaf backends may still be Dask, local execution or farm transports. They receive
ready leaves, never live Runtime references. A child does not start another
Runtime or own another capacity budget. Static composition does not require
waiting on intermediate results; independent ready children can progress together.

The containing result settles only when its required exports are available. Export
forwarding preserves the selected child producer and artifact evidence. Failure,
exhaustion and explicit failure-as-data have declared meanings. Stop closes child
registration before withdrawing its owned consumers; another parent needing
shared execution remains protected. Logical parent ownership is not exclusive
ownership of every descendant computation.

## Make dynamic composition explicit in the same model

Static Study Composition is the first feature: calling existing reusable graph
definitions from other definitions. Unknown extent, heterogeneous branching and
recursion are an explicit dynamic expansion mode of the composite definition.
That mode can await selected child outputs, record decisions and request more
children while retaining the same input/output and standalone/child contract.

A host continuation, explicit state machine or replayable recipe could implement
the dynamic mode. The architecture does not depend on checkpointing arbitrary
Python stacks. Start without crash recovery; persisted selected observations and
decisions can support replay later if required.

This explicitly revises the current blanket exclusion of result-dependent control
**for composite recipes**, while preserving the boundary for leaf bodies. Static
graphs remain completely inspectable before execution. Dynamic composites expose
their recipe, contracts, known calls and expansion/spend policy; their eventual
tree cannot be printed in advance. Each admitted child region is materialized,
validated and recorded before its own leaf work dispatches. “All eventual work
was in a fixed initial Plan” cannot remain a promise for this mode.

## Identity and reuse are part of the computation model

Keep these separate from the beginning:

- **Definition identity:** implementation/recipe and relevant dependency definitions.
- **Computation identity:** definition, configuration, resolved input identities
  and output contract under a stated dependency/freshness contract.
- **Occurrence identity:** a consumer request at a parent/path, with priority and
  ownership independent of its selected computation.
- **Realisation evidence:** expansions, decisions, child selections and final exports.

Finalize each leaf identity when its selected inputs are known. Support composite
answer reuse under a closed deterministic dependency contract; when dependencies
are discovered, validate a recorded dependency trace. The raw authored Plan is
neither of these complete keys. Child implementation changes must invalidate
affected composites even when the coordinating recipe text is unchanged.

Composite reuse checks named exported payloads and current applicability. Fresh
acquisition obligations execute even if downstream answers reuse. A new parent
occurrence records its own inputs and selections when it uses old evidence.
If complete composite reuse evidence is unavailable, re-expand and reuse leaves
rather than treating an unproven digest match as sufficient.

These are proposed semantics, not an assertion that automatic Python dependency
capture can make every script hermetic. Tool versions, external data, imports
and mutable values require explicit dependency declarations or captured bundles
appropriate to the promised reuse.

## Simplify the component boundaries around the common model

I would organize the rewrite around three capabilities:

| Capability | Responsibility |
| --- | --- |
| Definitions and IR | Common leaf/composite contracts, explicit calls, port references and validated serializable regions |
| Evaluation | Static expansion, dynamic continuation, input resolution, consumer ownership and admission |
| Execution and evidence | Durable attempts, artifacts, reuse selection/claims and replaceable execution backends |

The public API composes these. Authored executable definitions should not need
another facade registry to recover their implementation agreement. I would
likely combine the present authoring/facade packaging around this model, retaining
the executor-neutral durable core and portable IR contract. There is no need to
preserve four distributions merely to preserve separable responsibilities.
Exact packaging is secondary to testing those responsibilities.

## The first runnable slice that could earn this design

Keep an inner script importable and runnable alone. Call its same study definition
twice in a parent, wire its exports into downstream leaf operations, and inspect
both child boundaries before execution. Demonstrate one-slot progress, unchanged
leaf identities across standalone/child use when declarations and resolved inputs
are equivalent, different occurrence history, and correct invalidation for a
child implementation or declared source edit. Verify relative child inputs and
resources from a different parent directory.

Then add two parents sharing child computation and independent withdrawal. The
later experiments independently test a composite answer cache, including
unavailable exports and fresh-acquisition obligations, and a dynamic refinement
recipe on the same graph/port/occurrence model. Neither is a prerequisite for
static Study Composition. This sequence prioritizes the actual
script-reuse requirement while ensuring static composition does not become a
different authoring language from later dynamic composition.

Verification status: architectural proposal based on current source and earlier
local evidence. No rewrite, new runtime API or composite-cache implementation
was executed or adopted by this note.
