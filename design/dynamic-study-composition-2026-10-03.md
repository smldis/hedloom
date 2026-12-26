# Dynamic Study Composition: prepare, transform, then admit

Date: 2026-10-03. Status: candidate architecture for exploration, not an
accepted rewrite or implemented API. User use case: create or modify a child
before submitting it, potentially while a larger study is running. This extends
the [rewrite hypothesis](study-composition-from-scratch-2026-10-03.md) and
[static feasibility evidence](study-composition-feasibility-2026-10-03.md).

## Two capabilities, one study representation

Creating or editing a child before submission does not necessarily require
result-dependent execution. A parent can build an ordinary finite graph, inspect
and transform it, then include it before submitting the parent. This is useful
even when every input is already known.

When an earlier result determines the child's inputs, operations or topology,
the same preparation happens during evaluation. The parent observes that result,
constructs or transforms a child, and admits the resulting graph region. The
child may itself contain a dynamic recipe and repeat this process recursively.

The candidate combination is **first-class Study graph values with explicit
transformations, plus host-side asynchronous composite evaluation**. Graph
editing and the mechanism for suspending evaluation are independent choices.
Neither requires a scheduler or Runtime owned by each child.

## Global property review for a rewrite

User review, 2026-10-03: architecture discussion must inform implementation
choices, and the paper's global properties should be reconsidered for a rewrite.
The candidate above remains subject to that review across the whole evaluator,
including dynamic parents, static children and shared leaf work.

| Property or capability | Question the rewrite must answer |
| --- | --- |
| Correctness | Which input snapshot, task definitions and selected intermediate results must a completed answer agree with? |
| Minimality | What is a build across overlapping parents, what identifies one task, and when are repeats justified by retry, repair or fresh acquisition? |
| Early cutoff | If an upstream rerun preserves a relevant output, can dependent work remain reused? What equality does each port promise? |
| Self-tracking | How do recipe, operation, graph-transformation, tool and declared dependency changes invalidate evidence? |
| Dynamic dependencies | When a branch or generated child set changes, how is previous dependency evidence revalidated? |
| Impurity and volatility | Which nondeterministic results may be reused, and which observations must be acquired afresh? |
| Cached results and materialization | Which selected artifacts must exist, and what consistency remains promised when intermediates are omitted? |

These questions adapt
[Build Systems à la Carte](https://simon.peytonjones.org/assets/pdfs/build-systems-jfp.pdf),
especially §§2.1, 2.3, 3.6, 5 and 8.3–8.8. They do not assume that every
property must be maximized. For example, deep constructive traces trade away
general early cutoff and rely on stronger determinism assumptions.

Parallel progress, failure/iteration semantics, shared-consumer withdrawal and
the meaning of recorded evidence also need explicit project contracts. A
scheduler/rebuilder label alone does not establish these guarantees.

For each candidate, record the desired guarantee, assumptions, tradeoff,
discriminating counterexample and verification status. Useful cases include
changed input with unchanged exported content, an edited child implementation,
a changed discovery branch, a fresh nondeterministic observation under unchanged
terminal inputs, and overlapping parents sharing a child. Selecting an API or
continuation mechanism follows this comparison; this note adopts no new global
guarantee or runtime architecture.

## Make a Study an inspectable value

A definition called with arguments returns a Study value, usable as a root or
child. That value carries known graph regions, typed inputs and exports, exact
declared implementation bindings, source/resource origins and policies. A
dynamic value additionally carries an identified deferred recipe with declared
ports; it need not pretend that its eventual graph is already known.

Static operation calls, composite graph regions and deferred recipe calls belong
to one graph/port model. A Plan can remain its serializable execution view. This
does not introduce a StudyCall wrapper above Study, or require a separate user
object for each lifecycle label. Definitions, prepared values and Run receipts
have different responsibilities; optional edit-session syntax is ergonomics.

Prefer functional transformations returning a new Study value. They permit two
parents to customize a shared base without modifying each other's children.
Submission captures the accepted version; subsequent edits make another version.
Immutability of this representation does not automatically freeze external
files, Python globals or undeclared dependencies.

Illustrative API only, not runnable Hedloom syntax:

```python
base = characterize(subject, points=points)
child = base.replace_operation(measure, improved_measure)
parent = comparison(subject, candidate=child)
run = live.submit(parent)
```

The unchanged inner definition can still run standalone. Replacing an operation
must preserve the required port contracts, or explicitly rewire the graph and
exports. This example selects calls bound to the exact original `measure`
definition. A scoped semantic key can instead select one occurrence; it must
resolve unambiguously, rather than depend on an incidental numeric ID.
Adding a downstream operation and exporting its output are also
graph transformations, not changes to a previously started attempt.

## Three ways to customize a child

| Mechanism | What it changes | Appropriate use |
| --- | --- | --- |
| Definition arguments and declared extension points | Inputs, configuration and algorithm choices through the child's own recipe | Default for reusable studies; smallest coupling to inner structure |
| Typed graph transformations | Existing calls, edges, operations, appended work and exports | Structural customization after materialization |
| Deferred construction/transformation | Applies either mechanism when observed results become available | Runtime-dependent child shape or configuration |

Arguments that affect topology should regenerate the relevant graph through
its definition. Merely editing an argument field on an already-expanded graph
would leave stale calls unless the transformation also rebuilds that region.
Graph edits target materialized structure. To customize nodes that a dynamic
child has not created yet, provide recipe arguments/extension points or an
explicit transformation rule applied to later regions before admission.

These distinctions matter for minimal inner refactoring. A graph can expose
existing named nodes without converting its authoring language. However, stable
external edits to internals create a contract with those names and structures.
Prefer the child's public inputs or extension points where available; graph
rewrites support the broader capability when those interfaces are insufficient.

## Evaluate dynamic composites on the submit host

An asynchronous composite can await selected outputs, prepare a child using
ordinary Python, customize it, submit it through its parent context and forward
its exports. Calling the composite definition still constructs a Study value;
the coroutine starts only when the Runtime evaluates that occurrence.

Illustrative API, including proposed context and port semantics:

```python
@study(outputs={"metrics": METRICS})
async def campaign(ctx, subject):
    discovery = await ctx.run(discover(subject), key="discover")
    child = characterize(subject, points=discovery.points)
    child = child.replace_operation(measure, improved_measure)
    child_run = ctx.submit(child, key="characterize")
    return {"metrics": await child_run.output("metrics")}
```

The context is a capability for parent-owned observation and child admission.
It uses the shared Runtime, records ownership and causal selections, and exposes
settling output futures. Awaiting child completion suspends the host coroutine;
it consumes no leaf execution slot. Independent composite occurrences can
progress while this one waits. Expensive calculation belongs in leaf work;
graph preparation must not block the admission loop.

This direction has primary-source precedent:
[Parsl join apps](https://parsl.readthedocs.io/en/stable/userguide/apps/joins.html)
choose later work from results and settle returned futures without holding a
worker while waiting. This supports the coordination principle; it does not
establish Parsl as an implementation of the proposed editable Study value.

## Change the inspection promise, preserve admitted work

The current Study module promises a complete Plan before submission, and the
Hedloom ontology excludes branching on results. Supporting dynamic recipes
would explicitly change those contracts. The replacement promise should be:
**each graph region is materialized, validated and recorded before its leaf
work is admitted**. Before initial submission, inspection shows known regions,
deferred recipes, ports and applicable expansion policy. History then records
the actual expansions and decisions.

Admission checks the child's port wiring, operation/binding agreement, source
origins, policies and integration with the existing graph, including dependency
cycles. The accepted snapshot is not rewritten while its leaves execute.
Adaptive loops construct new occurrences; prior completed evidence remains
available. Edits to future work produce new child versions and admissions.

Static children can still flatten into the leaf dependency graph. Dynamic
boundaries need real evaluation state: outstanding observations, admitted
children and completion/export obligations. Boundary bookkeeping is therefore
useful behavior rather than another forwarding wrapper.

Parent stop closes further child admission before withdrawing its consumers.
Another parent that shares a computation retains its consumer. A child error
must settle the relevant observation/output with explicit failure semantics,
rather than leave a parent waiting forever. More specific budget, cancellation
and failure policies remain design choices to test.

## Choose continuation semantics according to the need

| Approach | Strength | Consequence | Recommendation |
| --- | --- | --- | --- |
| Host async coroutines/futures | Ordinary Python branches, loops and customized children | Live coroutine state is not a durable checkpoint | First implementation for exploratory studies |
| Explicit steps and serializable state | Inspectable transition state and deliberate restart points | Authors express control across steps | Add where restart and step inspection are concrete requirements |
| Deterministic recorded replay | Reconstructs controller progress from recorded observations and commands | Effects and changes to controller code require replay rules | Consider when transparent restart is essential |

[AiiDA WorkChains](https://aiida.readthedocs.io/projects/aiida-core/en/stable/topics/workflows/usage.html)
illustrate explicit outlines, serializable context and returning control to the
engine while subprocesses finish. Its
[process builder](https://aiida.readthedocs.io/projects/aiida-core/en/stable/topics/processes/usage.html#process-builder)
also illustrates inspecting and changing inputs before submission; this is not
evidence of arbitrary internal graph rewriting.

[Temporal's workflow definition contract](https://docs.temporal.io/workflow-definition)
illustrates deterministic replay: workflow commands must agree with recorded
history, and external effects are isolated from replay. Adopting that semantic
approach would require controlled observations and versioned recipes; recording
a few events around arbitrary Python is insufficient. No daemon, database or
Temporal dependency is needed merely to test host async composition.

Explicit-step evaluation and replay are alternative ways to preserve controller
progress. They are not additional mandatory layers above every static child.
Keeping graph values and admission records explicit permits later experiments
with either; it does not make existing arbitrary coroutines durable automatically.

## Identity, evidence and reuse

Keep definition/recipe identity, prepared graph revision, occurrence path and
selected leaf computation evidence distinct. Record which outputs were observed,
which controller/transform produced the next child, the accepted child revision,
its exact bindings and its exported producer selections. A transformed graph
should not lose the connection to its base definition or the applied changes.

Equivalent unchanged leaves can reuse evidence across base, customized and
standalone studies. Changed semantics invalidate affected computations and their
dependent selections. A display path or graph revision is not by itself a
complete leaf or composite reuse key. Source acquisition/freshness obligations
must still be honored.

[Build Systems à la Carte](https://simon.peytonjones.org/assets/pdfs/build-systems-jfp.pdf)
separates scheduling order from the logic determining recomputation and studies
dependencies discovered from values. That distinction remains useful here:
supporting dynamic expansion does not require choosing a whole-composite cache.
Replaying controller history for recovery is also different from answering a
new invocation from cached composite evidence.

## A discriminating first slice

Use one unchanged importable inner study in these situations:

1. Build and inspect it, replace one declared operation and append reporting,
   then use the customized graph inside a parent. The original runs unchanged.
2. Run discovery in a dynamic parent; use the observed points to create and
   customize that same child before admitting it. Inspect its accepted graph.
3. Run two such parents with one leaf slot. Check independent progress, child
   export settlement, compatible sharing and withdrawal of one parent.
4. Change a selected input or replacement implementation. Check unchanged leaf
   reuse and affected invalidation; distinguish child paths from computations.
5. Refuse incompatible rewiring before child admission. If a dynamic child has
   future regions, test an explicit transformation rule on their creation.

Then choose a concrete restart use case to compare explicit steps and replay.
Whole-composite caching and rewriting admitted work are independent experiments.

Verification status: source review of current Study/StudyBuilder and earlier
probes at Hedloom base `600341d`, plus primary-source literature checked on
2026-10-03. This note's API examples are sketches. No graph-editing facility,
dynamic engine, controller checkpointing or new execution experiment was
implemented or verified in this follow-up.
