# What object should be nestable?

**Status:** exploratory alternatives, not an adopted API or implementation.
Written 2026-10-03 after user review of the
[post-async research](nested-studies-research-2026-10-03.md). The user clarified
that the inquiry should explore an equivalent concept carrying the necessary
information, whether that is a Study, Plan, Flow or another object. A limitation
of today's authored Plan is a design input, not a reason to close that direction.

## Start from the capability

A parent should be able to request independently useful work, receive its named
outputs, and preserve how those outputs were obtained. The requested work may
itself request children. Equal identified computations should be able to reuse
evidence while distinct requesting contexts retain distinct history. Waiting
for children should not occupy their execution capacity.

Nesting and reuse are separable: a recorded child relationship need not imply
whole-child caching. But **reusable composite computations are a candidate to
investigate**, not something ruled out by the raw-Plan counterexample. The
previous recommendation to start with operation reuse is an implementation
sequence proposal, not a conclusion about what can ultimately be identified.

For comparison, use “composite computation” as a working description. It has
input and output contracts just as a leaf computation does. Its implementation
obtains its outputs through children; a leaf obtains them through executing a
body or command. This could become a broader meaning of Study or Flow rather
than another mandatory user-visible noun.

## What information belongs to it?

Keep a reusable definition, a bound request and its realised execution apart:

| Aspect | Information | When it exists |
| --- | --- | --- |
| Definition | Implementation/recipe identity, input/config/output contracts, relevant dependency definitions and execution obligations | Before a request |
| Bound request | Definition plus arguments and resolved input identities; evidence references locate the selected inputs | Once those inputs are resolved |
| Realisation | Child requests, observed outputs, branch decisions, selected record/try references and final export mapping | As execution proceeds |
| Consumer occurrence | Who requested it, parent/path, urgency, withdrawal and observed settlement | For each requester |

An artifact identity and an execution reference answer different questions.
Two distinct acquisitions can yield the same content identity; their consumers
may reuse one computation while recording different candidate provenance.
Likewise two child paths can request one shared computation. Use references in
consumer history without forcing every occurrence/try into the reusable key.

Necessary dependencies include code that selects children **and** child
implementations affecting the answer. Hashing a decision function alone is
insufficient if unchanged decision code invokes a revised child definition.
Relevant tools, data and environment dependencies need the same explicit
identity contract as leaf computations. This is not automatically hermetic
because the object contains a Python function.

## Three viable identity models

### 1. Resolved static computation graph

Take the Plan, bind implementations and source identities, and represent the
computation identities of its nodes and its export mapping. This gives a richer
object than the authored Plan document. Reuse can be justified by those bound
dependencies rather than by source locators.

Some producer identities can be derived before execution; content/declared
output identities require selected outputs. The current
[`prepare_invocations` / `finalize_invocation`](../exec/src/hedloom_exec/planned.py)
split already embodies that staged resolution for individual invocations.
`plan_bundles` refuses runtime output identity rather than pretending every
graph is fully resolved beforehand. A resolved graph could therefore become
available incrementally; the design should name its unresolved parts.

This candidate works naturally for static child graphs. Dynamic composition
still needs a recipe or a dependency trace describing how later graphs arise.
Plainly adding the known source fingerprints to today's document does not
settle all dynamic cases, but it fixes the specific A/B counterexample.

### 2. Identified composite recipe with a closed dependency set

Conceptually, and only under a complete dependency contract:

```text
request key = H(recipe and dependency-definition identities,
                configuration, resolved input identities, output contract)
```

The child graph can remain unknown. An ordinary operation's identity does not
require its output to exist; similarly, a deterministic composite can be
identified by what computes its answer before we know the children it will use.
Its execution may derive a graph from intermediate results, just as a leaf
body derives a value from its inputs. Its realisation records those decisions.

“Closed” means every dependency affecting the answer is pinned or explicitly
identified: including the child implementation definitions the recipe may use.
A supplied definition catalog could provide a conservative closure, at the
cost of invalidating for changed definitions on unused branches. This is an
alternative to tracing, not a claim that current Study captures such a closure.

For adaptive refinement, a composite request could include interval, tolerance,
integrand, refinement recipe and the assessment/combination definitions. Its
leaf assessment requests depend on interval and integrand, not tolerance. A
tighter tolerance changes the composite key while unchanged leaves still reuse.
An identical complete request could select a completed composite answer without
re-expanding it, subject to execution obligations and payload availability.

Recursion refers to the recipe definition by its identified definition, with
new bound arguments for each child. It need not hash an infinitely expanded
definition. Termination and repeated-request cycles remain separate questions.

### 3. Trace-validated composite with discovered dependencies

If a recipe can discover sources or implementations beyond its initial inputs,
its initial request key is only a lookup key. A previous realisation records
which dependencies were read. Reuse checks the recipe and those dependencies;
if a dependency changed or cannot be validated, evaluation resumes or restarts
to discover the relevant new branch. Branch-driving observations belong in the
trace, not just the final children's declarations.

This requires an explicit dependency-reading/request interface. Hidden reads of
files, mutable globals or network services cannot become a complete trace by
recording child Run IDs afterwards. Handling newly introduced dependencies and
changes in branch selection needs an executable correctness experiment.

Bottom-up hashing of a realised child graph is another useful identity, but
it is available after discovery. It may identify a realised structure or result;
alone it cannot perform the initial cache lookup that would avoid discovery.

## Freshness is a condition on composite reuse

A composite containing an obligatory fresh acquisition cannot simply reuse its
old answer and skip that acquisition. Two candidate treatments are:

- Run acquisition first and pass its selected artifact identity to a reusable
  composite. Different observations of equal content may then select the same
  composite computation, retaining new consumer provenance.
- Preserve acquisition inside the composite, but require fresh effects to run
  and validate selected downstream identities before the composite answer can
  be selected. This is a richer reuse protocol than one digest lookup.

Both preserve nesting. They differ in where fresh-effect obligations live.
Neither parentage nor a new object name makes those obligations disappear.
Failure/recovery policy and bounds that change the returned answer must also
participate in its meaning. A resource ceiling that only refuses execution can
remain receipt policy if it never turns exhaustion into a cached successful answer.

## Where could the concept live?

| Candidate | Interpretation | Main change to explore |
| --- | --- | --- |
| Study | A callable executable envelope, with either a static Plan implementation or a composite recipe | Broaden current Study beyond Plan + implementations; separate definition from bound request |
| Plan | An IR containing leaf and composite requests with common ports | Represent deferred expansion and resolved identities; revise current static-only node semantics explicitly |
| Flow | A reusable computation definition whose calls can be static or result-driven | Current Flow authoring runs during planning; runtime expansion needs a distinct, explicit evaluation mode |
| Separate composite object | Compose existing Studies/Runs first through an identified recipe and realised record | Smallest way to test semantics, but may duplicate concepts that later belong in Study/Flow |

Current [`Study`](../src/hedloom/study.py) stores a Plan, implementation mapping
and name; [`StudyBuilder`](../src/hedloom/__init__.py) materializes that Plan at
authoring time. These facts locate the current seam; they do not decide the
future boundary. There is no requirement to preserve those class shapes if a
better unified concept earns the change.

Execution mechanism is another axis. Any of these representations could use
submit-host continuations and the existing Runtime's leaf admission. Choosing
a composite node does not require a parent worker, another cluster, a donated
slot or a scheduler per subtree. Parent ports should settle on child exports,
with composed failure/withdrawal, rather than return unresolved live handles as
if they were result values. Shared computation should retain separate consumers.

## A discriminating next experiment

Use the existing adaptive case to compare a **closed recipe key** with a
**resolved/trace-based description**, without committing to a decorator name:

1. Pin recipe, leaf and fold definitions; identify inputs and tolerance.
2. Record each composite request, child derivation and exact exported evidence.
3. Repeat an unchanged request and demonstrate justified composite answer reuse.
4. Tighten tolerance: change the composite identity but retain unchanged leaves.
5. Edit the child implementation without editing the recipe: invalidate the
   composite correctly. Repeat for a changed branch-driving source.
6. Make equal content come from a new acquisition occurrence: retain distinct
   provenance while testing whether the reusable answer stays the same.
7. Include a fresh acquisition and prove it is never skipped by composite reuse.
8. Test recursive output composition with one execution slot and two parents
   sharing a child, including withdrawal and unavailable saved payloads.

The earlier probe established operation reuse and exposed the raw-document
gap; it did not test these composite identities. This note advances the candidate
models on paper. The next implementation should test their assumptions, not
merely add lineage fields around the current API and declare the design settled.
