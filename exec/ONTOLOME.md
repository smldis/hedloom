# Hedloom Exec Ontology

This is the ongoing self-study of the component rooted here. Briefly inhabit
its perspective as you work: what are you learning about what it is, why it
exists, and what it might become? Help this account evolve when you have
something useful to add.

## Purpose and scope

Hedloom Exec owns the durable lifecycle of one record at one planned invocation
and the tries made beneath it: a content-addressed record identity, an
append-only account of what each try intended and observed, immutable terminal
evidence, and reconciliation that decides whether a try may be claimed,
attached to, retried, or completed from existing evidence.

Launched automated work is **owner-bound**: it is not meant to outlive the caller that
started it, and a caller crash should take it down. The durable record
therefore exists for evidence and for skipping work already validly done, not
for reattaching to work still running from a previous life. The unit was first
built on the opposite premise; see `DECISIONS.md` for that correction and what
survived it.

## Mode of being

**Development state:** `prototype`

The unit studies whether a durable record can carry attempt evidence and result
reuse without absorbing any graph scheduling authority. Its evidence is the two
failure injections named by the architecture — acceptance without receipt, and
terminal state without a recorded manifest — reproduced locally against a fake
substrate, plus a boundary test showing that reconciliation reads no topology.

Keeping reconciliation independent of graph readiness is a chosen commitment.
The boundary test supports that separation in the exercised case; it does not
prove that the present record mechanism is the only useful way to achieve it.
The change to owner-bound lifetime taught this unit that a mechanism can remain
useful while its original justification changes. Whether each retained recovery
path still earns its complexity is an open question for use, not answered by
the fact that the path exists or its tests pass.

Those injections were designed under the superseded detached-lifetime premise.
They remain valid evidence about the protocol's behaviour in the indeterminate
window, which owner-bound lifetime narrows but does not remove: a submission
whose outcome is unknown may still have created work that needs killing.

Two substrates exist: in-process execution, the honest degenerate case where
work cannot outlive its caller, and direct `bsub -I` submission, which has
never contacted a real cluster. Pooled execution refuses.

The unit also now studies whether a sweep can be watched without being
disturbed. `hedloom_exec.watch` is an observer over records it does not own; its
evidence is that the owner's log is untouched after observation and that a
deliberately false observation changes neither an outcome nor what reuse
returns. Like everything else here that names `bjobs`, its parsing has never
met a real farm.

The unit now also studies whether content-addressed identity derived from a
Plan document makes rerunning honest. `examples/planned_refinement.py`
is the current evidence: three points and a reduction run, rerun with nothing
recomputed, then one point refined so that it and the reduction rerun while
its siblings are reused and the earlier results keep their own records.

## Current contracts

Delegated tries extend the durable attempt contract. Reuse selection precedes
request publication. Matching pending requests can be recovered with the same
ID. Exec owns request integrity, input-link evidence, response validation,
withdrawal and immutable result capture under the record claim. Waiting holds
no claim. Delegated returned values and file outputs carry content identities
for downstream reuse. Requests survive the departure of their consumers.
Ordinary launched work remains owner-bound. Cooperative access is assumed,
and cross-host NFS exclusion remains unverified.

Output identity now includes an explicit choice: economical producer identity,
full-byte content hashing for owned or borrowed files, or canonical author-declared identity
for filesystem outputs. Manifests retain identity and workspace/borrowed ownership.
Named returned values are captured individually and required missing names fail.
Borrowed payloads are never traversed for inventory, copied, frozen or deleted by
capture/retention; reuse checks accessibility without verifying the identity claim.
Each fresh dispatch identifier selects its own observation record; tries remain
retry/recovery evidence. Actual input identities, locations and exact producer
references are flushed as inputs_bound before submit_intent. Completed reuse and
attachment retain the original try's evidence. This shows that computation reuse
can cross an acquisition boundary without weakening the execution journal.

An addressed source may carry an explicit resolved identity from the caller.
Finalization uses that identity and retains the binding evidence for
`inputs_bound`. For historical inputs the facade supplies the exact producing
try and output port as identity and records the originating Run as evidence.
Exec checks the selected payload against captured evidence on request. For owned
outputs it checks workspace ownership and metadata or a recorded digest. For
borrowed files it requires a recorded content digest. This check is independent
of whether the producing try is eligible for reuse.

`execute` and `launch_or_attach` accept `publish_selection(Selection)`. Exec
owns the selected reference and publication diagnostics in `LaunchResult`,
`ExecutionResult`, and handled `ExecutionFailure` exceptions; accounting does
not depend on installing a publisher. Publication carries no consumer metadata
and precedes blocking launch. Workspace knowledge arrives separately; reuse and
attachment retain the selected try's recorded receipt, even after profile edits.
Publication failure is diagnostic and leaves computation unchanged. `execute`
holds one claim from selection through reconciliation so a competing caller
cannot redirect its result to a newer try. `AttemptJournal.snapshot()` reads
complete live journal lines and reports a torn tail. Acquiring the claim
allows repair of an unterminated final line after validating the complete
prefix. Invalid complete entries cause a refusal.

- Distribution: `hedloom-exec`, independently installable on Python 3.10 or newer,
  with no dependencies. It does not import `hedloom_flow`.
- `attempt_identity(computation_digest)` is a pure stable record identity, and
  the digest is the *only* thing that selects a record. Study name, authored
  key, Plan ID, placement, kernel and try number describe who asked or where it
  ran and are excluded, so two requesters declaring the same computation reach
  one shared record and the second reuses the first's evidence. `AttemptIdentity`
  carries no requester metadata, so identity equality is record equality.
  A missing or empty digest is refused rather than defaulted: there is no
  requester-derived fallback that would look content-addressed without being it.
  The shared-store change removed requester metadata from the identity
  rendering. The earlier Phase 1 change removed the sequence slot.
  Reuse follows the current rendering and requires record layout 7.
- What equal identity asserts is **equal declared computational dependencies**,
  under the existing author responsibility to declare them faithfully. It does
  not assert semantic equivalence, source immutability, or determinism, and it
  now carries that trust between studies rather than within one. An intentional
  independent repetition must declare a computational distinction, such as a
  seed or repetition index; renaming an invocation does not request one.
- A record has **no owner**. The `created` event carries the try, the operation
  and the declaration digest, and nothing that names a study, a Plan, an
  invocation or an authored key. Nothing in this unit answers "whose record is
  this?", "what did this replace?" or "is this path still current?", because a
  shared record has no single requester whose history those questions could be
  answered from. Two declarations are two records that coexist; which one is
  current is a property of the plan a caller holds, answered by comparing
  declarations rather than by asking the store.
- `ExecutionResult.record` and `.try_number` are how a caller keeps hold of what
  it executed: the record, and the try whose evidence was published or reused.
  A call that selected no try leaves both `None` rather than naming a plausible
  neighbour. Finding a record without such a reference is **discovery**, which
  this unit deliberately does not provide; study and run history belong
  elsewhere and are not approximated here.
- Two *simultaneous* requesters of one shared record are not coalesced. The
  record claim refuses the loser by name rather than making it wait, so an
  equivalent concurrent request reaches the right record and gets a refusal
  instead of a result. Waiting, coalescing and scheduler-side sharing are open.
- A record is named by that identity. A try workspace and every external job
  are named `<record>-<n>`; discovery, cancellation, and watcher matching use
  that try name, never the bare record identity.
- The public journal location is `records_dir/<identity>.jsonl`. The optional
  `work_dir` places try files beneath `work_dir/<identity>-<n>/`.
  When omitted, the lower-level API retains its
  fallback beside the records. Reusing a try follows its recorded workdir
  receipt, even if the current caller supplies a different `work_dir`.
- New journals begin with a header that declares layout version 7 and the record
  identity. Exec fsyncs the header in a temporary file and publishes it with a
  same-directory hard link that preserves any existing journal. Each terminal
  event contains its try's immutable manifest.
  Folding events gives each try its own cancellation, reuse and observation
  state and derives the record's current reuse selection. Older layouts
  require their matching reader.
- `journal.claim()` locks the journal descriptor across fold, try allocation,
  submission and publication. Reads, appends, and tail repairs use that
  descriptor throughout the claim. Cross-host NFS exclusion is unverified.
  `begin_try()` reserves and
  records the next unbounded try while that claim is held, and flushes it before
  any transport call. An allocated try with no submission intent is resumed,
  not skipped. Calling it without the claim is refused.
- `submit_intent` is durably flushed before any transport call. A synchronized
  `terminal` event commits the manifest, outcome, and success promotion
  together. After a torn terminal event, reconciliation re-observes the
  submitted work using its saved receipt.
  A second caller gets `ConcurrentClaim` rather than a wait, because a duplicate
  submission is the defect being prevented.
- A cancellation blocks only its try (`AttemptCancelled`), and a
  record created from different inputs is refused at the journal boundary
  (`StaleIdentity`) rather than only in `execute`.
- `launch_or_attach(...)` resolves to exactly one of `claimed`, `attached`, or
  `completed`, or raises. `UnrecoverableAttempt` is a supported outcome, not a
  defect: it reports a substrate that cannot answer questions about its own
  accepted work.
- A transport declares `discovery_is_authoritative`. This governs the negative
  answer only; a positive discovery is always usable, because the identity
  predates the submission that created the match.
- `SubmissionRefused` is the only submission failure that permits resubmission
  without discovery. Every other failure is indeterminate and holds the attempt
  in the crash window.
- `request_cancel(...)` records intent before contacting the substrate and is
  idempotent. Cancellation is never established by the call returning.
- `reconcile(...)` publishes disagreement between the record and the substrate
  as the terminal outcome `unreconciled` rather than normalizing it into
  success or failure.
- LSF handles carry a `kind`: `completed` for a finished `bsub -I` submission,
  `live` for a job found by discovery. `poll` asks LSF about a live handle
  rather than assuming absence, and a rejected submission raises
  `SubmissionRefused` instead of being published as the work failing. A
  `bjobs` that cannot answer raises rather than reporting "never accepted".
- `CommandUnavailable` is indeterminate. Only a missing `bsub` becomes a
  refusal, because only then is it certain nothing was accepted.
- `hedloom_exec.lsf.LSFInteractiveTransport` submits one `bsub -I` job per try
  with `-J <record>-<n>` and a mandatory `-W` walltime, and waits for it. LSF
  binds the job to the submitting client; the client stays in this process's
  group and requests `PR_SET_PDEATHSIG` on Linux, so the job does not survive
  its owner. External work is a command line, not an in-process callable.
  `SubprocessRunner` permits an explicit Linux `parent_death_signal`, defaulting
  to SIGTERM; pooled worker recycling selects SIGKILL so an immediate child
  cannot ignore owner death. The post-binding parent check covers death before
  the binding was installed. A real local test verifies a SIGTERM-ignoring
  command dies under the SIGKILL policy. This does not bind detached descendants
  or remove the remaining Python `preexec_fn` hazard; Exec imports no Dask and
  does not choose when a pool worker restarts.
- What a job asks for is resolved per invocation. `placement_options(bundle)`
  reads what the Plan requested; `settings_for(...)` resolves it over the
  transport's site defaults, which the invocation's own options win against.
  `app`, `queue`, `cores`, `memory_mb`, `licences`, `resources`, and `walltime`
  become `-app`, `-q`, `-n`, `-R`, and `-W` on that job alone, and the resolved
  `JobSettings` is carried on the handle into the published manifest, so a run
  can be asked what it requested without reparsing a command line.
- A declared licence is a request LSF arbitrates, not a count this unit keeps:
  `licences={"<name>": n}` becomes a `rusage` term, because the scheduler is
  the only party that knows how many exist and who holds them. Resource names
  are the site's, never invented here, and a name that could not be one is
  refused rather than interpolated into a requirement string.
- The placement vocabulary is closed. An option this transport cannot express
  as a `bsub` argument is refused before submission, because dropping a stated
  resource need would run the work under conditions nobody asked for. Two
  `rusage` sections are refused for the same reason rather than merged by
  guesswork; other sections, such as a site's `span[...]`, compose into the one
  requirement string LSF's grammar allows.
- `hedloom_exec.lsf.LSFPooledTransport` is a refusing boundary. Pooled execution
  should adopt `dask_jobqueue.LSFCluster` rather than reimplement worker
  lifetime.
- Neither is reexported from the package initializer: reaching an external
  scheduler is an explicit import.
- `input_digest(...)` digests only the bundle keys that determine a result:
  operation, command, arguments, cwd, declared inputs, and explicitly nominated
  `identity_env`. Queue, walltime, cores, host, and general `env` are excluded,
  so changing where work runs never invalidates what it produced.
- Attempt identity is that digest and only that digest. Changed
  declared inputs land at a different identity. Treating the selected
  manifest as a reusable result relies on the declaration faithfully identifying
  the computation and its dependencies; constructing a digest does not establish
  that assumption. Reuse soundness is a commitment under that assumption, not
  an unconditional observation about every caller.
- `scan_attempts(...)` reads every record under a root: identity, declaration
  digest, standing outcome and try, and creation time. It is the whole of what
  the store will say about a record, and it says nothing about requesters.
- `prepare_invocations` reads schema-5 Plan documents into symbolic invocation
  specifications; `finalize_invocation` binds selected artifact identities before
  each invocation enters execution. Exec imports neither Flow nor Dask. The
  producer identity default propagates declarations conservatively; content and
  declared identities introduce explicit equivalence boundaries. `plan_bundles`
  uses the same finalizer for producer-only inspection and refuses runtime modes.
- Sources are identified by their declared address and artifact kind
  rather than by authored-order source ID, so inserting an unrelated source
  invalidates nothing. `plan_bundles(..., source_fingerprints=...)` folds in an
  identity for what is *at* each address, supplied by the caller because
  resolving an address is not this unit's work. Without it, editing an input in
  place changes no declared fact and the work that read it is reused — stale,
  and the reason the parameter exists.
- `source_references(document, fingerprints)` returns the string each source's
  input bindings carry, paired with that source's own declaration. It exists so
  a run can deliver a declared external file to the body that named it, and it
  hands the address back **unresolved**: this unit still locates nothing, and
  returning a declaration is not acquiring the authority to read it.
- `resolved_inputs` carries upstream values for execution and never
  participates in identity: which values they are is already implied by the
  declared input digests.
- `execute(...)` refuses a bare `identity` for recorded work, because such an
  identity says nothing about what produced the result stored under it.
- Only `succeeded` is reused automatically. A failure may be the work's own
  verdict or something incidental to it — an OOM kill, a preempted node — and
  the record cannot tell those apart. A non-reusable terminal try is retained
  and the next launch allocates the next try without a fixed attempt limit.
  An in-process body failure records its unchanged one-line `error` and a
  bounded traceback, while printing the complete traceback immediately to the
  caller's standard error.
  `accept_for_reuse(...)` can explicitly promote an inspected terminal try
  with accessible artifacts. It records the actor and reason and defaults to
  the current try. `AttemptJournal.withdraw_reuse(try_number)` permanently
  disqualifies a terminal try while the claim is held. Withdrawing the
  selected try clears the selection without falling back to an older
  promotion. Both decisions preserve immutable manifests. Pins use separate
  events.
- Outputs are declared per invocation as `{"path": ...}` for a file the command
  wrote itself, `{"path": ..., "filesystem_kind": "directory"}` for a
  directory tree, `{"stream": "stdout"}` for a tool whose result is what it
  printed, or `{"value": True}` for an in-process return. Standard output is
  always captured to `stdout.log` as diagnostics and is never the result unless
  declared as one: a command that prints progress while writing its answer to
  disk is the ordinary case.
- Materializing a filesystem output records whether it is a file or directory,
  its address, size, and modification time; it never moves bytes. A directory's
  size is the sum of its recursively contained non-directory entries, and its
  modification time is the latest observed in the tree. On a shared filesystem
  the next invocation opens the same path, so the durable fact is the address
  rather than a copy.
- Each try runs in its own workspace, so a rerun after a failure cannot
  overwrite the evidence of what the previous attempt produced. Only declared
  outputs are recorded; anything else the command left behind stays as unnamed
  evidence. Exec creates the workspace exclusively before submission. A
  pre-existing path without an ownership marker matching this record's prior
  submission intent blocks launch, including when record roots share the same
  work root.
- A declared output's address is the try workspace path, and the try name is
  the only stable reference to it. There is no derived per-requester view: a
  name-shaped alias would have had to choose one requester's spelling for work
  that belongs to none of them.
- A declared filesystem output that does not exist with its declared file or
  directory shape after the work reports success fails the invocation.
  Publishing a manifest without it would let downstream work resolve an
  address to nothing. Empty files and empty directories are valid outputs.
- A bundle may carry `placement`, recorded as its own journal event before the
  substrate is touched and published in the manifest alongside what was
  observed. Requested, resolved, and observed are kept apart deliberately: a
  run that came out slow or misplaced is only explainable if they do not
  collapse into one fact. Placement never reaches the input digest, including
  its options: retuning a point's memory or moving it to another queue reuses
  the result it already produced rather than recomputing it.
- `hedloom_exec.watch` reads record journals, asks LSF once per refresh about
  every live job, and appends transitions to `<identity>.observations.jsonl`
  beside each journal. Every observation is keyed by try.
  The invariant is that an observation is evidence *about* a try,
  never a transition *of* it: the observer writes its own file, so the log that
  carries the ordering rules keeps exactly one writer, and nothing an observer
  records can change what an attempt concludes or what reuse returns. A watcher
  may be killed, restarted, or run twice with no effect on any result.
- Only state changes are recorded, which is what makes per-job **queue latency**
  derivable afterwards — the interval between `submit_intent` and the first
  `running` observation is the dispatch cost this project has been reasoning
  about without measuring.
- Job status is read with `bjobs -o "job_name stat"`. Default `bjobs` output is
  refused rather than parsed: it truncates job names and its columns shift when
  a pending job has no execution host, so a `PEND` row can be read as `RUN` —
  wrong in precisely the field being watched. A site whose LSF predates `-o`
  gets a refusal that says so.
- An attempt on a substrate that has no external job is left alone rather than
  given an invented state, and a job absent from LSF while the record says live
  is left to reconciliation, which owns the attempt.
- `Durability` is declared per invocation, never inferred from placement.
  `EPHEMERAL` touches no filesystem, requires no identity or `records_dir`, and reruns
  on every call. `RECORDED` runs the full protocol and can complete from
  committed reusable evidence.
- `RetentionPolicy` is operator-owned storage policy. All conditions in a
  rule must match and any matching rule can select a workspace. The global age
  floor overrides them. Policy-level `keep_latest` defaults to zero.
  A rule preserves standard logs only when `keep_logs` is enabled.
  Unknown keys, empty rules, malformed sizes or durations, and a single outcome
  named as a bare string are refused at validation.
- `prune.survey(...)` reports measured workspace sizes and explains exclusions
  without creating directories. Pinned, non-terminal, unreconciled, and
  recent tries are excluded. Successful and reusable tries can match a rule.
  Candidates must be within `work_dir` and carry the ownership marker for the
  exact try. For a positive revision count, the caller supplies a verified
  projection of protected tries from run history.
- Apply holds exclusive, nonblocking locks against shared facade run locks
  on both work and records roots when they differ. It rechecks each candidate
  under its nonblocking record claim.
  `workspace_removal_pending` durably withdraws reuse before deletion, and
  `workspace_removed` confirms completion. An interruption leaves pending
  work resumable. Journals, manifests and retained standard logs remain.
  Positive revision policies also require the facade's maintenance gate.
- A pin is one durable, attributable promise over one terminal try workspace:
  Hedloom refuses to prune it, records a frozen inventory and content digests
  in the record, and `verify()` detects additions, removals, or drift. Pins are
  never stored in the workspace, never implied by reuse acceptance, and become
  explicitly void as `layout-changed` when the record layout moves.
- Pinning may remove write bits as an accident-catching guardrail, but this is
  not operating-system enforcement: the owner can restore them, open file
  descriptors survive, and a writable parent permits rename. The contract is
  refuse, detect, and record—not prevent. Unpinning appends a release event and
  can restore the modes captured privately when the pin was made.

## Contribution to the parent

The unit contributes durable attempt identity, terminal evidence, and sound
reuse to the repository's author-plan-execute-evaluate vision. It is the first
unit to own any part of *execute*, and with Hedloom Flow it now composes one
runnable vertical slice: author a flow, plan it, execute it, edit one input,
and rerun with unchanged work skipped and the earlier results retained under
their own records.

## Exclusions

Hedloom Exec owns no graph. It does not decide readiness, order invocations,
release successors, retry, or replan; those remain outside it, and the boundary
is tested by reconciling an attempt from a record that carries no topology. It
does not own Dask transports, worker pools, placement enforcement, policy
resolution, or the study lifecycle. It records where
outputs are but owns no artifact store, performs no transfer between
filesystems, and does not verify author-declared identities. Explicit content
outputs hash every file byte; pin verification remains separate. Retention removes only selected
try-workspace bytes; it never removes record evidence or external artifact
addresses. It reads a Plan document but neither
produces nor validates one, and it resolves no declared address: derivation
consumes only what the Plan already states.

Owner-bound lifetime is enforced by `bsub -I` plus local process-group and
`PR_SET_PDEATHSIG` discipline, not by any lease or heartbeat this unit owns.
The local half of that guarantee is demonstrated with real processes and
signals; LSF's half — that an interactive job dies with its client — is assumed
and unverified, and `examples/lsf_preflight.py` exists to check it on a real
submit host. The subprocess layer is exercised end to end against a fake
`bsub`/`bjobs`/`bkill` on PATH. Queue admission, scheduling, and resource
enforcement are untested.

Resource requests are *stated*, never enforced or reasoned about here. Whether
a site admits the requirement string this unit composes, whether its licence
resource names match what a plan authored, and whether contention resolves
sensibly are all facts about the farm; `examples/lsf_preflight.py --licence
<name>` is where they can be checked. Nothing counts licences locally, queues
work, or waits for a token: handing the need to the scheduler that owns the
count is the design, and a placement whose substrate cannot arbitrate its
declared resources will not say so.

Reuse soundness depends on inputs being *declared*. An operation whose result
depends on an undeclared file, wall-clock time, or a mutable network resource
is not honestly reusable, and no digest detects that; the unit records what an
author claims rather than verifying it. That trust is now shared: one shared
record serves every caller declaring the same work, so such an error reaches
whoever declares it.

The unit also owns **no discovery**. `scan_attempts` walks a directory, which
is fine at prototype scale and wrong at any other, and it can answer only
"which records exist and what did they compute". Finding a record from a study
name, a run, a date, or an operator's memory is not possible here and is not
being approximated: a caller keeps the record and try its execution reported,
or it has no reference. Study and run history belong elsewhere.

## Child composition

There are currently no child units.
