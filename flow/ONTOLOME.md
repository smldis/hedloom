# Hedloom Flow Ontology

This is the ongoing self-study of the component rooted here. Briefly inhabit
its perspective as you work: what are you learning about what it is, why it
exists, and what it might become? Help this account evolve when you have
something useful to add.

## Purpose and scope

Hedloom Flow owns generic, Python-authored definitions of operations and reusable
static flows, plus the immutable normalized Plan IR produced by explicit
planning scopes. It makes planned invocations, dependencies, nested flow
boundaries, policies, artifact contracts, and named outputs inspectable before
any execution boundary. It also owns data-only source declarations with a
filesystem address or structured selection, an artifact contract, and fixed
source/output reference value classes.
It also owns one non-reexported experimental instrument that lowers a validated
Plan, explicit implementation registry, and injected decoded source mapping to
inspectable Dask Delayed values. This instrument tests Plan sufficiency; it is
not a public or general execution surface.

## Mode of being

**Development state:** `prototype`

The current runnable API studies whether ordinary Python authoring can produce
one deterministic, executor-neutral graph while retaining explicit contracts
and nested flow structure. Its tests and tool-free example provide
evidence for ordered collection fan-in, scoped authored Plan identity, the
static distinction between addressed artifact sources and ephemeral operation
outputs, and a bounded local Delayed lowering of those contracts.

Inspectability, immutability, early validation, and the separation between
planning and runtime authority are chosen commitments. Repeatable graph
construction also relies on the author's flow-building Python making the same
choices from the same declared context; the API does not enforce that discipline.
The Delayed instrument supports Plan sufficiency for its bounded case. Whether
the same declarations remain a useful handoff as consumers' needs evolve is an
open hypothesis, not settled by retaining the instrument inside this unit.

## Current contracts

Delegated operations extend authoring with explicit body-free declarations,
using the same static input, config and output references as automated
operations. The explicit implementation kind survives Plan serialization. Delegated
implementations carry only their kind, and their placement policy is null.
Python implementations carry their kind and body identity. Output content identity and
JSON values become bound at execution. Flow owns the declaration and early
validation of supported bindings.

Runtime identity sharpens the boundary between a static Plan and execution:
Flow fixes topology, placement, execution mode, and output identity/ownership;
exact downstream computation identities may become known later. The authoring
surface supports producer identity by default, file content identity, and
filesystem declared identity. Borrowed declarations require declared identity or file content identity
and omit a workspace path. Unsupported combinations refuse during declaration.

Authored operations and flow boundaries always resolve readable keys: explicit,
then existing operation sweep spelling, then `function_name.N` per boundary and
function name. Explicit/generated collisions refuse in either order; distinct
definitions cannot share one automatic name base. Counters and ownership roll
back after failed authoring. Automatic keys are deterministic for unchanged
construction. Same-name insertions can renumber them; unrelated functions do
not. Low-level unkeyed Plans remain representable. Keys carry no computation
or execution identity.

- Distribution: `hedloom-flow`, independently installable on Python 3.10 or newer;
  the base package has no dependencies, and the optional `dask` extra pins
  `dask==2026.7.1` for the experimental instrument.
- Python API: `hedloom_flow` exposes immutable planning model values and the
  `@operation`, `@flow`, `plan(...)`, `input_artifact(...)`, policy, and
  contract-authoring surfaces.
- `file(...)`, `directory(...)`, `stdout(...)`, and `returned(...)` accept a
  kind string or an existing `ArtifactContract` as `kind=`. Both forms
  normalize to the same Plan output contract. The output constructor still
  determines the binding, including its filesystem shape, stream, or value
  representation.
- Authored operation calls are legal only in an explicit planning scope, and
  operation bodies do not execute during planning.
- Flow bodies are ordinary authored Python that constructs a static graph;
  avoiding external side effects in those bodies is an authoring responsibility.
- A planning handle carries a reference and an artifact kind, never a value.
  Reading one as a value is refused: `HandleUsedAsValue` — both an
  `AuthoringError` and a `TypeError` — is raised for truth-testing and for
  equality, the two readings Python would otherwise answer silently. Ordering,
  arithmetic, iteration and attribute access already raise. Handles remain
  hashable by identity, which is the identity under which repeated source
  declarations are shared.
- Plan IR is immutable, validates operation bindings and artifact dependencies,
  preserves nested flow boundaries, and provides deterministic plain-data and
  JSON inspection.
- Plan schema **5** is the only supported Plan format. It declares operation
  execution mode and output identity/ownership. No legacy Plan reader or migration
  is provided. Runtime identity does not change static graph shape or placement.
- `address(...)` declares an opaque source address as canonical data.
  `input_artifact(address, artifact=...)` records an external source without
  resolving, reading, or decoding it. A source is identified by exactly those
  two declarations, so declaring the same artifact at the same address twice
  is one source rather than two.
- `ArtifactInput(address, artifact)` holds a source declaration outside a
  planning scope. Its address can be an `ArtifactAddress` for a file or an
  `ArtifactSelection` with a resolver name and immutable selection data.
  Passing it to an operation as a scalar or collection member registers a source
  in the current draft. Flow preserves the selection and validates its shape.
  Its meaning and resolution belong to the consumer of the Plan.
- External source references have inspectable value class `artifact`; ordinary
  operation-output references have value class `ephemeral`.
- `artifacts(kind)` declares a required, non-empty ordered collection input.
  Its binding retains member order and its dependencies contain one edge per
  member with an explicit zero-based position.
- Operation and flow call views may carry an explicit key. Keys share one
  operation/flow namespace within their containing boundary and may be reused
  only in distinct scopes. Keyed invocation and boundary IDs, and edges between
  keyed invocations, derive from that scoped authored identity.
- Keys are Plan identity only. They are never cache keys, scheduler keys,
  attempt identities, runtime identities, or sequential slots.
- Cross-edit stability is scoped: automatic keys and their descendants may
  change after earlier calls of the same function are inserted. Unrelated
  function calls do not renumber them. Explicit keys provide stable meaning
  across edits only when enclosing boundaries are also stable. External source
  IDs and fallback edges involving sources remain authored-order identities.
  The low-level model still permits manually constructed unkeyed Plans.
- Explicit module `hedloom_flow.experimental.local_dask` consumes a validated Plan,
  exact `OperationIdentity`-keyed callables, and a complete source-ID mapping of
  already-decoded values. Each lowering has a fresh Dask-key namespace and
  returns immutable mappings for invocation tasks, named output projections,
  and pre-optimization invocation keys. Neither package initializer imports or
  reexports it.
- The experimental lowerer accepts only option-free `local` policy and
  resource-free used operations, builds no second readiness graph, performs no
  source I/O, and has no compute, submit, persistence,
  cancellation, publication, or scheduling method. Callers explicitly choose
  whether and how to compute returned Delayed values.
- `submit(...)` is a refusing boundary that raises `NotImplementedError`; it
  grants no executor contract.

## Contribution to the parent

The unit contributes static operation/flow planning and inspectable Plan IR to
the repository's broader author-plan-execute-evaluate vision. Only the planning
contract is promoted through the parent composition node.

## Exclusions

Hedloom Flow does not own execution meaning, public or general operation
execution, local or remote scheduling, placement enforcement, a working
`submit(...)`, general Dask lowering, Dask Distributed/Futures, LSF transport,
retries or attempts, persistence, address resolution, real
accessibility checking, artifact publication, materialized operation outputs,
runtime artifact values, recovery, plugins, dynamic or result-dependent
replanning, production hardening, runtime study ownership, or the complete
study lifecycle. It does not provide sequential editing helpers. The archived
sequential convenience is inactive historical material, not an API or backlog.

## Child composition

There are currently no child units.
