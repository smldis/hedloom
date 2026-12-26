# Study Composition without a rewrite

Date: 2026-10-03. Status: bounded feasibility evidence and implementation
proposal, not an adopted API. Follows the user's question whether the
[rewrite hypothesis](study-composition-from-scratch-2026-10-03.md) is achievable
incrementally. **Yes for static reuse of a scripted study.** The current graph
model and Runtime already support the essential execution behavior.

## What was demonstrated

The [probe](probes/static_study_composition.py) imports the unchanged
`examples/grid_refinement.py` study. A research adapter exposes its original
authoring function through existing Flow machinery; the parent calls it twice
and wires their verdict outputs into an additional operation.

Run from the containing ASS checkout:

```sh
.venv/bin/python hedloom/design/probes/static_study_composition.py
```

Verified in the ASS Python 3.11.16 / Dask-distributed 2026.7.1 environment:

- The original study has 10 invocations; the composed parent has 21 and five
  implementation bindings. Both child paths survive in invocation addresses.
- After standalone execution, all 20 child invocations select the same records
  and try numbers as the standalone study. Their exported verdicts match.
- Repeating the parent reuses all 21 invocations.
- The parent also completes with an empty record store and local capacity one.
- A different parent planning default changes the naive adapter's child
  invocation policies. This is a demonstrated gap, not acceptable final behavior.

The probe uses temporary isolated records, runs and work directories, then
removes them. Its assertions and printed summary are the reproducible evidence.
It executes local Python and shell work; it establishes no real-farm behavior.

This is not a supported child-study API: accessing
`StudyBuilder.build.__wrapped__` is research wiring. The example is importable
and has a guarded standalone entry point. Its operation bodies, configuration
and module-owned `trapezoid.awk` resource are unchanged. Arbitrary scripts with
import-time execution or working-directory-dependent resources are not covered.

## Why the current engine can do it

[`StudyBuilder`](../src/hedloom/__init__.py) currently opens a fresh Plan draft on
every call. [`PlanDraft`](../flow/src/hedloom_flow/authoring.py) refuses nesting
active drafts, but its existing Flow call path already authors a child region
inside the current draft. It scopes keys, records hierarchical boundaries,
wires named outputs and rolls back invalid calls. The existing
`test_nested_static_branch_and_fan_in_normalize_to_one_plan` also checks that
nested flows normalize to one validated Plan.

The [Plan model](../flow/src/hedloom_flow/model.py) already carries those
boundaries. Runtime readiness executes their leaves in the same graph; no child
Runtime, blocked coordinator operation or new capacity owner is needed.
Boundaries and study names do not become a new leaf computation identity, as
the standalone-to-parent reuse experiment verifies for this example.

## The smallest useful change

Keep the inner `@study` and its standalone call. Give its builder a supported
composition path: outside a parent, build the usual Study; inside a parent,
author the same recipe into a named child boundary and return its output handles.
The exact calling syntax remains open. This challenges the rule that every
StudyBuilder call must create a separate draft, without allowing two drafts to
share foreign handles accidentally.

Most work would be in the Hedloom facade and Flow authoring, with focused
changes to their contracts and tests:

1. Retain the original recipe explicitly instead of relying on `__wrapped__`.
2. Preserve scoped child defaults, explicit operation/call policies and a
   declared rule for any parent override. Today the draft has one planning
   default; the demonstrated wrapper inherits it silently.
3. Merge exact child implementation bindings, including explicitly supplied
   mappings. Reject incompatible operation definitions or bindings rather than
   substituting whichever body was registered last. The probe covers the
   example's ordinary decorator-bound implementations only.
4. Expose named outputs in the parent's scope and retain child identity and
   occurrence paths for inspection. Repeated children must have distinct paths
   while equivalent leaf computations remain reusable.
5. Preserve declared source/resource resolution. Verify an unchanged inner
   script from a different parent directory and check implementation/source
   edits invalidate the appropriate leaf selections.

The static graph shape already fits the current Plan schema. No evidence from
this experiment requires replacing durable attempts, reuse selection, Dask or
the Runtime scheduler. Additional child-specific history metadata may warrant
a later representation change; basic static execution does not depend on it.

An alternative is importing an **already-built Study** as a graph fragment.
That would remap invocation, source and boundary IDs and references, merge
bindings, and expose parent-scope outputs while retaining already-resolved
policies. It better serves materialized graphs and avoids reauthoring, but needs
more graph-remapping work. This path was not prototyped here. Start with the
scripted-builder use case; do not add a graph importer merely to cross the
existing decorator boundary.

## Limits of the conclusion

Static Study Composition is feasible incrementally, but the feature has not
been implemented by this research adapter. A public slice still needs the
policy, binding and input-resolution guarantees above and their discriminating
checks. No estimate of implementation effort follows from the small adapter.

Result-dependent expansion would require a separate evaluation/continuation
capability, with selected observations and ownership made explicit.
Whole-composite caching requires a sound recipe/dependency or validated-trace
contract, not a raw Plan digest. Both remain open extensions rather than
prerequisites for reusing a static inner study with minimal author refactoring.
