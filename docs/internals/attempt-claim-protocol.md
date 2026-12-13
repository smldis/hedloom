# The record claim and try protocol

This page documents the synchronisation in `hedloom_exec`: one durable record,
the numbered tries beneath it, and the writes that make a try recoverable and
its result reusable.

The TLA+ model in
[`AttemptClaim.tla`](attempt-claim/AttemptClaim.tla) predates the record/try
split. It modelled one old sequence identity, so its single attempt corresponds
most closely to one try now. Its counterexamples established the ordering and
exclusion rules that the current implementation retains, but it does not model
try allocation or reuse promotion. Its old filenames and state vocabulary
are historical, not the layout contract below.

Record creation and `SomeoneCompletes` were added later, in 2026-08, and are
current rather than historical: they model how a record becomes visible today
and are the reason that question has a checkable answer instead of a note.

## Names and layout

One declared computation has one record identity, whoever asks for it:

```text
attempt_identity(computation_digest)
    -> hedloom-<blake2b-80bit>
```

The requester is not a component. Two studies, or two authored keys, declaring
the same computation select the same record. That makes the exclusion below
load-bearing in a way it was not when every study had its own namespace: a
concurrent equivalent request now reaches *this* record rather than a private
one, and is refused by name rather than made to wait. Reuse of a published
result still succeeds; what is refused is a second live claim. Coalescing or
waiting for the holder is a scheduler question and is not answered here.

The Phase 1 rendering removed the old sequence hash slot. A record must
declare layout version 2. Readers refuse missing or unsupported layouts.
Use fresh record and work roots when upgrading from layout 1. Keep the old
roots for inspection with their matching checkout.

Each execution within a record has an unbounded non-negative try number. The
workspace, LSF job name, discovery key, cancellation key and watcher key are
all the strict try name:

```text
<record>-<try>
```

The record directory is shared by its tries and contains:

```text
layout                 # integer 2
events.jsonl           # append-only events, every event names its try
claim.lock              # advisory record claim
manifest/<try>.json     # immutable terminal evidence for one try
```

Try workspaces live under `work_dir` outside the record directory. This
separation preserves a failed try while a later try runs under the same record.

A new record is **published atomically**: it is built aside with its `layout`
already in it and renamed into place, so the directory never exists while
declaring nothing. That matters because a record that exists and declares no
layout is exactly what a directory Hedloom never made looks like, and that
refusal has to stay unambiguous. Losing the rename to a concurrent caller is
not a failure — their record is the same record. A caller that meets a record
already claimed is refused by name with `ConcurrentClaim`, never by a missing
layout.

## The claimed transition

`execute(..., Durability.RECORDED)` performs the stateful work under one record
claim:

```text
with journal.claim():
    validate layout and identity
    fold every event into its own TryState
    reconcile any visible manifest awaiting a terminal event
    return committed reusable evidence if selected
    resume an allocated try that has no submission intent,
        otherwise begin_try() reserves the next number
    flush try_started
    prepare that try's workspace
    flush submit_intent
    submit or discover using <record>-<try>
    append submit_receipt when available
    reconcile
    atomically publish manifest/<try>.json
    append terminal with the manifest reference and success promotion
```

`begin_try()` both reserves and records. It is refused unless the caller holds
the record claim, and its `try_started` event is flushed before workspace work
or any transport call. A crash after allocation but before `submit_intent`
therefore resumes the same try; it cannot silently consume a number or cause
two jobs to share one.

The claim is `flock(LOCK_EX | LOCK_NB)` on `claim.lock`. It is non-blocking on
purpose: a second caller receives `ConcurrentClaim` instead of waiting while a
first caller may be inside a blocking `bsub -I`. A filesystem that silently
implements `flock` only per host does not satisfy this protocol.

## Recovery and publication order

Three orderings carry the recovery argument:

1. `try_started` is durable before any transport call, so all later evidence
   has one already-reserved number.
2. `submit_intent` is durable before the transport is asked to accept work, so
   a lost receipt is recovered by discovering the exact try name. Discovering
   the bare record would report a false negative and risk duplicate farm work.
3. `manifest/<try>.json` is atomically visible before `terminal` is appended.
   The same event records the outcome and automatically promotes a successful
   try for reuse.

Publication remains under the record claim. The older protocol released its
claim before reconciliation; the model found that two publishers could then
leave the journal verdict and fixed manifest disagreeing. Per-try immutable
manifests remove cross-try replacement, while claimed publication retains one
writer for the same try.

The journal fold determines the reusable try. If a crash leaves a manifest
visible before `terminal` is written, the claim holder can reconcile that
manifest and append the event. Reuse starts at the committed journal event.
An observer reports an incomplete final journal line. A claim holder repairs
that tail after validating the complete prefix.

`accept_for_reuse(...)` checks the terminal evidence and artifact access
before recording `reuse_accepted` with the actor and reason. It defaults to
the current try and accepts an explicit try number. Pins are recorded
separately. Under the claim, `journal.withdraw_reuse(try_number)` records
`reuse_withdrawn` and makes its try permanently ineligible. If that try was
selected, the selection becomes empty without falling back to an earlier
promotion. The withdrawn try retains its manifest.

## Folding is per try

The record fold partitions every mutable field before projecting a current
state. In particular, these are never sticky across tries:

- phase, handle, result and manifest;
- `cancel_requested` and `cancel_reason`;
- `reuse_accepted`, `reuse_reason`, and `reuse_withdrawn`;
- placement and diagnostics;
- watcher observations and their timestamps.

Compatibility accessors on `AttemptState` project only the current try. They do
not merge an earlier cancellation, acceptance or observation into a later run.

## Cancellation and watching

Cancellation is per try. `request_cancel(...)` records intent under the record
claim and calls the substrate with `<record>-<try>`; `bkill -J` never receives a
bare record name. A successful return still establishes only requested
cancellation, not a terminal outcome.

The watcher scans record directories but joins scheduler rows by strict try
name. Its `observations.jsonl` entries carry the try number, and deduplication
is per try, so a later try may independently pass through the same queue states.
Observations remain evidence about work, never state transitions of it.

## What the model still establishes

The historical model remains useful for the local safety rules it actually
checked:

- with an honoured claim and publication under it, at most one matching job is
  live and record evidence agrees with the published outcome;
- recording terminal state before evidence is visible violates
  `TerminalHasEvidence` even without a crash;
- a silently ineffective lock can leave a live job without a truthful durable
  trace, then permit a duplicate;
- a detached substrate with inaccurate negative discovery cannot be recovered
  safely; refusing is better than guessing;
- creating the record in two visible steps lets every caller refuse and the
  work go undone, while violating no invariant at all. `MCSplitCreate` is that
  mutation and `MCAtomicCreate` is the repair; the difference between them is
  the whole reason a temporal property exists here.

Executable tests cover record layout, allocation, per-try folding, and
recovery in `test_claim.py`,
`test_try_allocation.py`, `test_fold_partitioning.py`,
`test_recovery_names.py`, and `test_watch_keys.py`.

## Not modelled

- Filesystem guarantees beyond the assumed advisory exclusion, atomic rename,
  append and fsync behaviour. The mount configuration remains operational fact.
- Dask scheduling. The record owns no readiness or topology, and
  `hedloom_exec` imports neither `hedloom_flow` nor Dask.
- Retry, retention or pin policy. Phase 1 supplies unbounded mechanical tries;
  later phases decide what to retain and protect.
- Liveness beyond record creation. `SomeoneCompletes` is checked, and it is
  the only temporal property here; nothing says whether a farm finishes.
