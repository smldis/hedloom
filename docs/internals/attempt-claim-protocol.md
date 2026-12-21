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

Record creation and `SomeoneCompletes` were added later, in 2026-08. They
check the requirement that a fully initialized record becomes visible in one
step.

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

The Phase 1 rendering removed the old sequence hash slot. The journal header
must declare layout version 7 and match the record identity. Readers refuse
missing, mismatched, or unsupported headers.
Use fresh record and work roots when upgrading from earlier layouts. Keep the old
roots for inspection with their matching checkout.

Each execution within a record has an unbounded non-negative try number. The
workspace, LSF job name, discovery key, cancellation key and watcher key are
all the strict try name:

```text
<record>-<try>
```

The journal and optional observation log live directly under `records_dir`.
When `work_dir` and `records_dir` are the same, try workspaces are siblings
of those files:

```text
<identity>.jsonl               # header, events, and advisory claim
<identity>.observations.jsonl  # optional scheduler observations
<identity>-<try>/               # one try's workspace
```

A new record is published by writing and fsyncing the header in a temporary
file in `records_dir`, then hard-linking it to the final name. The link makes
the complete header visible atomically and leaves an existing journal intact.
A concurrent creator opens and validates the winning journal. The header is
separate from the event sequence, which starts at zero and records a try
number on every event.

## The claimed transition

`execute(..., Durability.RECORDED)` performs the stateful work under one record
claim:

```text
with journal.claim():
    validate layout and identity
    fold every event into its own TryState
    return committed reusable evidence if selected
    resume an allocated try that has no submission intent,
        otherwise begin_try() reserves the next number
    flush try_started
    prepare that try's workspace
    flush submit_intent
    submit or discover using <record>-<try>
    append submit_receipt when available
    reconcile
    flush terminal with the complete manifest, outcome and success promotion
```

`begin_try()` both reserves and records. It is refused unless the caller holds
the record claim, and its `try_started` event is flushed before workspace work
or any transport call. A crash after allocation but before `submit_intent`
therefore resumes the same try; it cannot silently consume a number or cause
two jobs to share one.

The claim is `flock(LOCK_EX | LOCK_NB)` on `<identity>.jsonl`, opened read-write
with append mode. The same descriptor serves claimed reads, writes, and
tail repair. A second caller receives `ConcurrentClaim` while the first
holds the claim. Tests exercise exclusion across local processes. Cross-host
NFS exclusion remains unverified.

### Delegated requests

A [delegated operation](../guide/delegated.md) uses the same selector and
claim. Layout 7 is required for every record. A single `delegated_request` event stores
the exact binding, request, digest and workspace ownership. Exec publishes
the prepared workspace by renaming it into place. A matching submission
can finish interrupted setup using the same request ID.

The claim is released during the wait. An observer captures a response and
copies declared payloads into a private directory inside the try. Under
the claim it checks the exact request and response again before publishing
the terminal manifest. A concurrent withdrawal commits a cancellation under
the same claim. Only the first terminal event is authoritative. A crash may
leave an unreferenced staging directory. Its presence cannot satisfy a
consumer. Pruning the try removes its contents under the ordinary rules.

## Recovery and publication order

Three orderings carry the recovery argument:

1. `try_started` is durable before any transport call, so all later evidence
   has one already-reserved number.
2. `submit_intent` is durable before the transport is asked to accept work, so
   a lost receipt is recovered by discovering the exact try name. Discovering
   the bare record would report a false negative and risk duplicate farm work.
3. One synchronized `terminal` event commits the manifest, outcome, and any
   automatic success promotion.

Publication remains under the journal claim. The historical model
found that concurrent publishers could leave separately written evidence and
verdicts disagreeing. The journal now stores both in the same terminal event.

The journal fold determines the reusable try from complete events. An
observer reports an incomplete final line. A claim holder validates the prefix
before removing that tail. If that line held the terminal event, the attempt
remains submitted and reconciliation polls the saved receipt again.

`accept_for_reuse(...)` checks the terminal evidence and artifact access
before recording `reuse_accepted` with the actor and reason. It defaults to
the current try and accepts an explicit try number. Pins are recorded
separately. Under the claim, `journal.withdraw_reuse(try_number)` records
`reuse_withdrawn` and makes its try permanently ineligible. If that try was
selected, the selection becomes empty without falling back to an earlier
promotion. The withdrawn try retains its manifest.

Prune writes `workspace_removal_pending` under the claim before deleting
owned workspace files. This event also permanently withdraws reuse. Only
verified completion publishes `workspace_removed`. A later apply can
resume pending removal under the same claims and ownership checks. A
missing workspace with no removal event remains unexplained.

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

The watcher scans record journals and joins scheduler rows by strict try name.
Its `<identity>.observations.jsonl` entries carry the try number, and deduplication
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

- Filesystem guarantees beyond the assumed advisory exclusion, atomic publication,
  append and fsync behaviour. The mount configuration remains operational fact.
- Dask scheduling. The record owns no readiness or topology, and
  `hedloom_exec` imports neither `hedloom_flow` nor Dask.
- Retry, retention or pin policy. Phase 1 supplies unbounded mechanical tries;
  later phases decide what to retain and protect.
- Liveness beyond record creation. `SomeoneCompletes` is checked, and it is
  the only temporal property here; nothing says whether a farm finishes.
