# Authoring a study

Hedloom's `Study` is the executable part of a wider inquiry: a named Plan
together with its implementations. An inquiry may involve several executions,
revised questions, and decisions made from their evidence. This authoring
surface does not own that wider lifecycle. See
[reading results](results.md#reading-a-completed-run-runresult) for the distinction between
execution success, an evaluation verdict, and an accepted conclusion.

Three decorators describe work; Runtime submission starts execution.

| You write | What it is | When its body runs |
| --- | --- | --- |
| `@operation` | one unit of work, with declared inputs, config and outputs | at `submit`, on whatever substrate its placement names |
| `@flow` | a reusable strategy that wires operations together | once, at *authoring* time, to build a static graph |
| `@study` | the named top-level execution envelope | once, at authoring time; calling it plans and spends nothing |

The consequence worth internalising early: **calling an operation does not run
it.** It records an invocation and hands back a handle. So a flow body cannot
branch on a result — it never has one — and that is what lets a Plan predict
everything that will run before anything is spent.

The snippets below abbreviate the runnable
[`grid-refinement example`](../../examples/grid_refinement.py). It integrates
`exp(-x)` by the trapezoid rule at three grid resolutions — small enough to read in one sitting,
and analytic, so its answer can be checked rather than believed.

## Authoring an operation

`@operation` here is `hedloom_flow`'s decorator, wrapped so the body it already
kept is remembered as callable under the operation identity the Plan records.
The body is real code that runs later:

```python
GRID = artifact("grid-declaration")

@operation(config={"key": parameter(str), "steps": parameter(int)},
           outputs={"grid": file("grid.txt", kind=GRID)})
def write_grid(out, *, key: str, steps: int) -> None:
    out.grid.write_text(GRID_TEMPLATE.format(key=key, steps=steps, ...))
```

(`examples/grid_refinement.py`)

### `config` vs `inputs` — the distinction that decides reruns

* **`config`** is data folded straight into that invocation's identity — a
  step count, a tolerance. Two invocations of one operation with different
  config are different attempts, full stop. There is **no dependency edge**,
  because nothing has to run first to produce a step count.
* **`inputs`** are artifacts: references to another invocation's declared
  output, or to a source declared outside the plan. Every input becomes a
  dependency edge, and the invocation cannot start until its producer has
  finished.

```python
@operation(inputs={"grid": GRID},
           outputs={"result": file("quadrature.txt", kind="quadrature-result")})
def integrate(grid, out):
    ...
```

### `out.<name>` — writing where the executor will look

A body that declares a file or directory output receives an `out` argument **if
and only if its signature names `out`**. `out.grid` is a path inside that
attempt's own workspace, at exactly the location the executor checks
afterwards. The two cannot drift apart because they are the same declaration,
read once.

The `kind=` argument to `file`, `directory`, `stdout`, and `returned` accepts
a kind string or an artifact contract. For example, `file("grid.txt", kind=GRID)`
is equivalent to `file("grid.txt", kind="grid-declaration")`. Consumers can use
`inputs={"grid": GRID}`, and each producer can choose its own path.

The constructor determines the output representation. A shared kind does not
make a file, directory, stdout stream, and returned value interchangeable.
A successful run must leave the declared filesystem shape behind. Directory
metadata records recursive payload size, and empty files and directories are
valid.

Asking `out.<name>` for a name the operation never declared raises
`AttributeError` rather than resolving to something unexpected. A body that
declares only `returned(...)` or `stdout(...)` outputs is not handed `out` at
all.

### Returning a value, or returning a command

A body that computes values returns a mapping keyed by its declared output names.
Missing required names fail the invocation; there is no whole-return fallback:

```python
@operation(inputs={"result": QUADRATURE},
           outputs={"estimate": returned(kind="integral-estimate")})
def estimate(result) -> dict:
    ...
    return {"estimate": value}
```

A body that wants a command run **at its placement** returns `shell(...)`
instead of calling a subprocess itself:

```python
@operation(inputs={"grid": GRID},
           outputs={"result": file("quadrature.txt", kind="quadrature-result")})
def integrate(grid, out):
    return shell("awk", "-f", RULE, "-v", f"out={out.result}", grid)
```

Returning a `Shell` rather than running a subprocess is what lets the command
reach a placement. Locally it is a subprocess bound to this process's lifetime.
Give the operation an `lsf(...)` policy and the **identical body** puts that
same command on its own `bsub -I` job with that invocation's queue, cores and
licences — a one-line change on the operation, not a different body:

```python
@operation(..., policy=lsf(queue="normal", cores=1, memory_mb=2048))
def integrate(...):
    return shell("awk", "-f", RULE, "-v", f"out={out.result}", grid)
```

`pooled()` is the third choice. Which of the three to reach for, and what each
costs, is [where placement is configured](sites.md#placement-kinds) — the
authoring side is one keyword either way.

Placement is not identity-bearing, so moving an operation between the three
reuses everything it already produced rather than recomputing it.

The rule underneath all of this:

> **A body decides what runs; it never decides *whether* it runs.**

Reuse, identity, ordering and placement are settled before the executor calls
the body, so writing Python inside an operation cannot acquire scheduling
authority.

## Authoring a flow, and a study

A `@flow` body is ordinary Python that runs once, at authoring time:

```python
@flow
def refinement_sweep(points):
    measured = []
    for point in sweep(points, key="key"):
        grid = write_grid(key=point["key"], steps=point["steps"])
        measured.append(estimate(integrate(grid)))
    return {"verdict": compare.named("compare")(measured).verdict}
```

A study is the same planning shape one level up, plus a stable authored
definition name. Each submission separately chooses the name recorded in
[run history](discovery.md). The decorated function is a **family** of study
instances: its arguments change inputs, while every instance retains the
family's name:

```python
@study(name="grid-refinement", default_policy=local())
def grid_refinement():
    return refinement_sweep.named("refinement")(POINTS)

subject = grid_refinement()     # -> a Study. Nothing spent.
assert subject.name == "grid-refinement"
```

Omit `name=` and Hedloom infers `module.qualname`, using the same default as
operation and flow definitions. An explicit definition name gives a short, stable
`--study` filter; `submit(name=...)` chooses the run-address namespace. Output
names do not name a study: returning `{"psf": psf}` still leaves this study named `grid-refinement`.

**What the study returns is what it exports**, and those names are how the run
is read afterwards — `run.outputs["verdict"].value`, never an aggregate over
whatever happened to run last. Export everything a reader of this study needs,
including a measurement that a later step also consumes; see
[reading results](results.md#what-the-study-produced-runoutputs).

`default_policy` is where work runs unless a call says otherwise.

Call the decorated function to obtain a Study before submitting it:

```python
with runtime(site) as live:
    receipt = live.submit(grid_refinement(), name="grid-refinement")
    run = receipt.wait()
```

### Handles are references, never values

```python
grid = write_grid(key="coarse", steps=8)    # a handle, not a path
if grid:                                    # HandleUsedAsValue (also TypeError)
    ...
```

`__bool__` and `__eq__` both raise. Answering `True`, or comparing handles by
name, would be an answer about the *reference* and silently wrong about the
*result* — no handle has a value yet to be true, false, or equal to anything.

### `sweep` — stable readable keys

`sweep(points, key=...)` opens a keyed scope: every call inside takes
`<point-key>:<operation>` unless it names its own key.

```python
for point in sweep(points, key="key"):
    grid = write_grid(key=point["key"], steps=point["steps"])
```

`key=` may name a field on each item, or be a callable
(`key=lambda item: item.key`, used in `../../studies/ota_pvt.py`).

An otherwise unnamed call gets `function_name.N` within its containing boundary.
Adding a different operation does not renumber it; adding the same operation
can. Sweep and explicit keys preserve semantic labels across edits. These are
Plan addresses, not computation identities: equal declarations still reuse.

The eight lines that do it, and why the same trap is live in other DAG builders,
are in [how `@study`, `@flow` and `sweep` work, and how that
compares](../internals/mechanism.md).

### Stable paths for revision retention

Give the study a stable definition name and use `.named(...)` on the
invocation and each flow that encloses it. In the example above, a call to
`compare` has the study name `grid-refinement`, flow key `refinement`, and
invocation key `compare`.

For a sweep, pass a stable `scope=` key and make `key=` resolve to a
semantic point identifier that survives reordering and edits. Within the
containing flow, give each point's calls distinct explicit names.

```python
from hedloom import flow, operation, parameter, returned, study, sweep


@operation(config={"steps": parameter(int)}, outputs={"value": returned()})
def measure(*, steps):
    return {"value": steps * steps}


@flow
def measure_point(steps):
    return measure.named("measure")(steps=steps)


@study(name="grid-study")
def grid(points):
    outputs = {}
    for point in sweep(points, key="id", scope="grid"):
        point_key = point["id"]
        outputs[point_key] = measure_point.named(f"point-{point_key}")(point["steps"])
    return outputs


subject = grid([{"id": "coarse", "steps": 8}, {"id": "fine", "steps": 16}])
```

The `coarse` invocation's lineage includes study `grid-study`, sweep
`grid`, point `coarse`, flow `point-coarse`, and invocation `measure`.
Reordering the points keeps those paths stable. Editing `steps` can
select a new computation along the same path. Renaming a path segment starts
a separate lineage. Scope, point, flow, and invocation keys are case-sensitive,
and Hedloom stores the segments separately so punctuation cannot merge paths.

With positive `keep_latest`, Hedloom preserves every selection whose stable
path is ambiguous, including calls with generated keys or sweeps without a
declared scope. See the [revision window](retention.md).

## Before spending: `summary()`

`Study.summary()` renders every invocation, its operation and the placement it
resolved to, and spends nothing:

```python
subject = grid_refinement()
print(subject.summary())
```

```
study grid-refinement
plan schema 4: 10 invocations, 0 sources
  coarse:estimate    grid_refinement.estimate    local
  coarse:integrate   grid_refinement.integrate   local
  coarse:write_grid  grid_refinement.write_grid  local
  compare            grid_refinement.compare     local
  fine:estimate      grid_refinement.estimate    local
  fine:integrate     grid_refinement.integrate   local
  fine:write_grid    grid_refinement.write_grid  local
  medium:estimate    grid_refinement.estimate    local
  medium:integrate   grid_refinement.integrate   local
  medium:write_grid  grid_refinement.write_grid  local
```

`subject.name` is its authored definition name, retained as `study_name` in
run history. It does not select the computation record: a record is selected
by the computation an invocation declares, so a study that declares the same work as another one
reuses that work rather than repeating it under its own name, and neither
study owns the record; see
[how a study becomes work](../internals/mechanism.md). `study.plan` is the
exact document `submit` will run — not a second, hand-written description of
it.

`hedloom.visualize` draws the same thing two other ways; see
[looking at a study before running it](results.md#looking-at-a-study-before-running-it).

## What a study cannot do, and will not learn quietly

There is **no result-dependent control**. A flow body runs at planning time and
produces a fixed graph, so a Plan still predicts what will run. A `retry=`,
`max_iterations=` or `until=` argument on `submit` is **the tripwire, not a
feature** — if a study needs to branch on a result, raise it rather than working
around it. The open architectural question is recorded in
`docs/vision/open-concepts.md` at the repository root.

*Staged* Plans are a different thing: the caller may author a later Plan
after an earlier Run supplies ordinary values. The
[nested-studies example](../../examples/nested_studies.py) demonstrates this
using [caller-level stages](running.md#caller-level-stages).
Each plan is still fully determined when authored; a later stage is authored only
after an earlier one produced ordinary Python values. See
[internals](../internals/index.md#staged-plans).


## Editing and rerunning a script

For a complete entry point and interactive edit/run loop, see
[running manually from a script](running.md#running-manually-from-a-script) and
[working in IPython](running.md#working-in-ipython).

Rerunning a script with IPython `%run` or reloading its module may redefine an
operation from the same source file and qualified function name. Edited source
gets its own implementation fingerprint. Newly built studies use the matching
registered definition; existing studies and previously captured Plans retain
their matching bodies rather than silently using the latest replacement.
Different source functions cannot claim an already registered operation name.
Moving a study definition within its file does not create a name collision.

Registration pins selected function code with a shallow globals mapping. Later
source edits can supply a new function to a new Run without replacing a queued
Run's chosen code. Mutable objects, closures, imported libraries and external
state are not fully snapshotted or hermetic. Declare changing dependencies as inputs or configuration;
source-unavailable bodies still require explicit version discipline.
