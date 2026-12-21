# Hedloom Exec

Hedloom Exec owns one record for one planned invocation and its declared inputs,
with one or more tries beneath it. It is the durable half of
execution: the part that must survive the process, worker, and scheduler that
happened to start the work.

The problem it exists for is narrow and specific. Once a batch system accepts a
job, that job outlives whatever submitted it. If the submitting process dies
before learning the job's identity, a naive retry creates a duplicate and a
naive abandon loses it. Neither is acceptable on shared compute, so identity
has to live somewhere durable and be chosen *before* submission.

```python
from hedloom_exec import (
    AttemptJournal, InProcessTransport, attempt_identity, input_digest,
    launch_or_attach, reconcile,
)

bundle = {"operation": "double", "arguments": {"value": 21}}
identity = attempt_identity(computation_digest=input_digest(bundle))
journal = AttemptJournal("attempts", identity.rendered)
transport = InProcessTransport({"double": lambda value: value * 2})

result = launch_or_attach(journal, transport, bundle)   # 'claimed'
state = reconcile(journal, transport)                   # 'succeeded'

# Running the same call again attaches or completes; it never reruns.
launch_or_attach(AttemptJournal("attempts", identity.rendered), transport, bundle)
```

The first line of `records_dir/<identity>.jsonl` declares layout version 7 for new records
and the record identity. A terminal event commits the try's immutable manifest,
outcome, and any automatic success promotion for reuse. The journal also records explicit
acceptance and permanent withdrawal. Try workspaces and batch jobs are named
`<record>-<n>`. With no separate work root, workspaces are siblings of the
journal. The advisory claim locks the journal itself. Use fresh storage when
upgrading from earlier layouts. Layout 7 is the only supported journal format.

Storage policy is inspectable before it is destructive. A
`RetentionPolicy` contains named rules whose conditions narrow one another;
`prune.survey(records_dir, policy, work_dir=...)` reports candidate
tries, excluded tries, reasons, and measured reclaimable bytes without
creating or deleting anything. It excludes non-terminal or unreconciled
tries and pinned or recent workspaces. Successful and reusable tries can
match a rule. Candidates must carry the ownership marker for the exact try.
`RetentionPolicy.keep_latest` defaults to zero. A positive count requires
the caller to supply a projection from complete run history.

Apply takes exclusive, nonblocking locks on the work and records roots
and rechecks every candidate under its record claim. `workspace_removal_pending` withdraws
reuse before deletion. `workspace_removed` confirms completed removal.
Interrupted deletion can resume under the same checks. Journals and
manifests stay intact, record contention skips the candidate, and
`limit_bytes=` bounds one pass. For positive revision policies, use
`hedloom prune --apply`, which also verifies run-history coverage under
the facade's maintenance gate.

A pin protects one terminal try when another tool or report holds its path.
It lives in the record, not the workspace, and carries the operator, reason,
record layout, and a digest inventory. Hedloom refuses to prune an active pin;
`verify(pin, layout=...)` detects drift or reports that a layout change voided
the promise. Removing write bits is only a guardrail: it does not revoke open
descriptors, stop the owner restoring permissions, or prevent a rename from a
writable parent. The enforceable contract is refuse, detect, and record—not
prevent.

## Rerunning without repeating work

Declare what an invocation depends on and let the identity be derived from it.
Rerunning then skips work whose inputs are unchanged, and reruns work whose
inputs moved:

```python
from hedloom_exec.durability import Durability, execute
from hedloom_exec.reuse import input_digest

bundle = {
    "operation": "solve",
    "command": ["solve", "-b", "tt.in"],
    "inputs": {"model": "sha256:aaa"},         # what the result depends on
    "identity_env": {"TOOL_ROOT": "/opt/toolchain/2026.1"},
}

result = execute(lsf, bundle, durability=Durability.RECORDED, records_dir="records")
result.record        # 'hedloom-<20 hex>' — this declaration's record
result.try_number    # the try whose evidence was published or reused
```

The bundle is the whole request. Nothing identifies the caller, because a
record has no owner: two callers declaring the same work select one record and
the second reuses the first's evidence. Queue, walltime, cores, and general
`env` deliberately do **not** participate either, so retuning resources never
invalidates a result. Change the model, and the declaration lands on a
different record and runs; the earlier record stays exactly where it was,
neither overwritten nor declared obsolete. Which record is "current" is a
property of the plan you are holding, so it is answered by comparing
declarations rather than by asking the store.

This trusts your declaration, and the trust is now shared. An operation that
reads an undeclared file is not honestly reusable, and no digest will notice —
and under one shared store that error reaches whoever declares the same work,
not only the study that made it. An intentional independent repetition must
declare a distinction, such as a seed or a repetition index; naming a second
invocation differently does not request a second execution.

Run the evidence with:

```console
python -m pip install -e .
python -m pytest -q
```

`tests/test_failure_injection.py` holds the observations that matter: a
substrate that accepts work and then loses the receipt, a controller that dies
between terminal status and recording it, and a site that cannot be asked
whether it accepted anything. The first two must resolve to exactly one job and
no rerun; the third must fail loudly rather than guess.

## The end-to-end slice

`plan_bundles(...)` turns an Hedloom Flow Plan document into content-addressed
bundles, so a rerun skips what is unchanged. Run it:

```console
PYTHONPATH=src:../flow/src python examples/planned_refinement.py
```

```
First run — nothing is published yet
  ran     point-medium   a6f0cf46bcb7
  ran     point-coarse   fc7add2a366f
  ran     point-fine     b9f4de332091
  ran     compare        634f63ac1fb4

Third run — the fine grid refined to 512 steps
  reused  point-medium   a6f0cf46bcb7
  reused  point-coarse   fc7add2a366f
  ran     point-fine     4d4cfd81fd6a
  ran     compare        6dc68ab1d541
```

The coupling is to the Plan *document*, not the package: nothing imports
`hedloom_flow`, so the base distribution stays dependency-free and any producer of
the schema-5 document works. Earlier Plan formats require their matching checkout. An invocation's digest changes exactly when
its own declaration or any ancestor's does, which is what makes the edited
point and its reduction rerun while the untouched points are reused.

## Outputs that are files

Most real commands write their answer to disk and print progress. Declare which
files matter; the rest stays as unnamed evidence:

```python
execute(
    lsf,
    {
        "command": ["solve", "-b", "point_tt.in"],
        "outputs": {"raw": {"path": "point_tt.out"}},
    },
    durability=Durability.RECORDED,
    records_dir="records",
    work_dir="/nfs/studies/sweep",
)
```

The attempt runs in its own directory under `work_dir`, and the manifest
records each declared output's address, size, and modification time. On a shared
filesystem that is the whole of materialization — the next invocation opens the
same path, and nothing is copied. `result.address("raw")` gives it back.

Standard output always lands in `stdout.log` as diagnostics. It becomes a result
only if an operation declares `{"stream": "stdout"}`. A declared output that
never appears fails the invocation rather than publishing a manifest that points
at nothing.

The `created` event records the try, the operation, and the digest of the
declaration — and nothing else. There is no requester on a record and no
derived per-requester view of outputs: the try workspace, named
`<record>-<try>`, is where a declared output lands, and `ExecutionResult`
hands back the record and try that produced it. Finding a record without such
a reference is discovery, which this unit does not provide.

## Running on LSF

One selected invocation becomes one `bsub -I` job with its own name, resource
request, and exit status:

```python
from hedloom_exec.durability import Durability, execute
from hedloom_exec.lsf import LSFInteractiveTransport

lsf = LSFInteractiveTransport(
    defaults={"walltime": "30", "queue": "normal", "cores": 4}
)
execute(
    lsf,
    {"command": ["solve", "-b", "point_tt.in"], "cwd": "run/tt"},
    durability=Durability.RECORDED,
    records_dir="records",
)
```

The constructor sets site defaults. What an individual job asks for comes from
the placement the Plan resolved for it, which the driver puts on the bundle:

```python
{
    "command": ["solve", "-b", "point_ss.in"],
    "placement": {
        "requested": {
            "name": "lsf-direct",
            "options": {
                "queue": "bigmem",
                "cores": 16,
                "memory_mb": 32000,
                "licences": {"spectre": 1},
            },
        }
    },
}
```

That job, and no other, is submitted with
`-q bigmem -n 16 -R rusage[mem=32000,spectre=1]`. A licence is *declared*, never
counted here: LSF knows how many exist and who holds them, so the request goes
to the scheduler that can arbitrate it — use the resource name your site
configured, and check it with `lsf_preflight.py --licence <name>`. An option
this transport cannot express as a `bsub` argument refuses before submission
rather than being dropped, because running the work without a resource it asked
for is not the same experiment. None of it reaches the input digest: retuning a
point's memory reuses the result it already produced.

Interactive submission is the mechanism, not a concession to human use: LSF
ties the job to the submitting client, so it cannot outlive the work that
wanted it. The client stays in this process's group and asks the kernel to
signal it if we die, which closes the one gap LSF does not. `-W` is mandatory
as the bound that survives everything else failing.

One job per invocation costs one queue dispatch, which is negligible for work
that runs for minutes and ruinous for work that runs for seconds. It buys a
per-invocation resource request, `bkill`, logs, accounting, licence arbitration by
LSF, and failure isolation. Short repetitive steps are what belong on a pooled
`dask_jobqueue.LSFCluster` instead; `LSFPooledTransport` marks that boundary and
currently refuses.

Concurrency is a separate matter: each simultaneously running job holds a
blocked client on the submit host, so the practical limit is your site's
per-user process and pending-job policy.

The subprocess layer runs for real against a fake `bsub`/`bjobs`/`bkill` on
PATH, and `tests/test_owner_bound.py` proves with real signals that a spawned
child dies when its owner is `SIGKILL`ed. What no local test can establish is
LSF's own guarantee that an interactive job dies with its client. Check that on
a submit host when you have one:

```console
python examples/lsf_preflight.py --queue normal
```

It verifies command availability, interactive admission, `bjobs -J` lookup, that
a composed resource requirement is admitted (add `--licence <name>` to include
one of your site's licence resources), and whether a running job actually
disappears once its client is killed. If the last check fails, the direct
mode's premise is wrong.

Worker pools, placement enforcement, retries, and graph scheduling are outside
this unit — see
[`ONTOLOME.md`](ONTOLOME.md) for the owned boundary and
[`DECISIONS.md`](DECISIONS.md) for what is settled, what is open, and what
would change our minds.
