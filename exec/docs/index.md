# Hedloom Exec

Hedloom Exec owns the durable lifecycle of one record at one planned invocation,
and the tries made under that record.
It is the first unit in this repository to own any part of *execute*, and it
deliberately owns only the part that must survive a crash.

The design follows from one asymmetry. After a batch system accepts a job, that
job outlives the worker, executor, scheduler, and client that submitted it. A
transient handle therefore cannot be the authority for it. Attempt identity is
chosen from planning facts *before* submission, written durably before the
substrate is touched, and used afterwards to find work whose receipt was lost.

## What the record guarantees

Each new record is an append-only `<identity>.jsonl` with a layout-7 header
that names its identity. Exec fsyncs the complete header in a temporary file
in the records directory and publishes it with a hard link. A try is reserved
and recorded under the claim on the journal descriptor. Submission intent is
flushed before any transport call.
The terminal event commits the immutable manifest, outcome, and automatic
promotion on success.

Folding the journal identifies the selected try for reuse. Operator acceptance
can promote a terminal try, and withdrawal permanently disqualifies its try.
Withdrawal clears the selection when it names the selected try. The immutable
manifest remains available by try number. Layout 7 is the only supported
format and supports delegated requests. Their submission point is a resolver response
in the try workspace. Exec validates it and records the captured artifacts
and response digest together in the terminal manifest.

Recorded `execute(...)` selects the exact try for either implementation kind.
Pass `None` as the transport for a delegated invocation. A pending
`ExecutionResult` carries a request and releases the journal claim.
`observe_request(result)` checks that same request once. It can return a
diagnostic while the submission remains correctable, or a terminal result
whose value may be a negative decision. Exec leaves the timing of checks to Run.

`launch_or_attach(...)` resolves to `claimed`, `attached`, or `completed` — or
raises `UnrecoverableAttempt`, which reports a substrate that cannot say
whether it accepted work. That exception is a supported result. Guessing in its
place is what produces duplicate farm jobs.

## Transports declare what they can answer

A transport moves one try to a substrate and reports observations. It never
decides readiness or releases successors. Its `discovery_is_authoritative` flag
governs the *negative* answer only: a positive match is always usable, because
the identity predates the submission that created it.

## What each transport is, and what it has met

| Transport | What it does | Evidence |
| --- | --- | --- |
| in-process | The honest degenerate case: accepted work cannot outlive its caller, so discovery is trivially authoritative. | Every test, and every domain study in this repository. |
| `hedloom_exec.lsf.LSFInteractiveTransport` | One `bsub -I` job per try, owner-bound through the `bsub` client. | Has reached a **real LSF installation**, through the sequential kernel: argv, `-J` try name, an artifact chaining between jobs, failure recording and reuse. Concurrency and the `bjobs` parser remain fake-only. |
| `hedloom_exec.lsf.LSFPooledTransport` | Nothing. A refusing boundary that names the seam rather than letting a caller reach a half-implementation. | — |

The name collision is worth stating plainly: **the pooled transport that works
is `hedloom_run.pooled.LSFPooledTransport`**, not this unit's. It adopts
`dask_jobqueue.LSFCluster` rather than reimplementing worker lifetime, and it
lives in `hedloom-run` because holding a second cluster open is a readiness
concern. This unit keeps only the refusal.

A Dask *transport* — one that submits attempts as Dask work — does not exist.
That is a different thing from `hedloom-run`'s Dask *kernel*
(`hedloom_run.graph`), which decides readiness over whatever transports this
unit provides and does not belong to this unit at all. See `DECISIONS.md` and
`hedloom-run`'s own documentation.

## Evidence

`tests/test_failure_injection.py` reproduces the two failure injections the
architecture named as decisive, locally, against a fake substrate whose state
outlives its caller. Both must resolve to exactly one job and no rerun. A third
test holds the boundary: reconciliation succeeds from a bundle carrying no
dependency information, so this unit has not absorbed graph scheduling
authority.

See [`DECISIONS.md`](../DECISIONS.md) for what is settled, what is open, and
what would change our minds.

```{toctree}
:maxdepth: 1
:caption: Reference

api
```

```{toctree}
:hidden:
:maxdepth: 1

../DECISIONS
```
