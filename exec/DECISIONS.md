# Hedloom Exec decision ledger

A living ledger, not an authorization record: it says what is settled, what is
open, and what observation would change each answer. The code and its tests are
the evidence, and every row here is meant to be true of the unit as it stands.

How the unit came to be built this way — the process revision that replaced
per-phase work orders, the premise correction that inverted the lifetime
argument, and what an adversarial review found — is in the unpublished
`design/development-process-2026-08-03.md`. That is history; this is not.

## Delegated results (2026-12-20)

A delegated try survives the last consumer because its resolver can work
offline. Layout 7 records the request before publication and makes acceptance
and withdrawal compete for one terminal event. Automated tries retain the
existing owner lifetime. Layout 7 is required for every record. Only a declared
delegated implementation can enter the exchange.

A producer record alone cannot identify a returned decision. A later try
can resolve differently, so delegated JSON carries a canonical content
digest. File outputs carry a digest of the accepted copy. Reuse verifies
that copy before delivery. Local tests in `test_delegated_exchange.py` cover
recovery, correction, replacement and competing observers. Cross-host NFS
exclusion remains unverified.

## Storage location names (2026-09-26)

The record store argument is `records_dir`; the optional per-try file location
is `work_dir`. `AttemptJournal`, `scan_attempts`, `execute`, `survey`, and pin
selection use these names where they expose a record or work location. Without
`work_dir`, low-level execution uses the records location, and a reused try
keeps its original receipt. This breaks old Python keywords deliberately and
does not rewrite saved evidence.

## Selection publication and accounting

Exec owns selection accounting. Results and handled failures retain the selected
reference and publication errors, with or without a publisher. The publisher
receives an actual try before blocking launch, then its workspace binding; it
has no computation identity, claim or lifecycle authority. Publication failures
are diagnostic. A single claim covers `execute` selection and reconciliation.
Local tests verify before-submit visibility, failure attribution without a
publisher, and stable results when a rival advances the record after release.

## Settled by evidence in this unit

| Question | Answer | Evidence |
| --- | --- | --- |
| Can a durable record own external attempt identity? | Yes, if identity is chosen before submission. | `test_acceptance_to_receipt_loss_attaches_and_never_duplicates` — one job, one run, after a lost receipt across a restart. |
| What must a site provide for recoverable execution? | Either atomic acceptance-to-receipt, or lookup by an identity chosen beforehand. | `test_acceptance_to_receipt_loss_fails_loudly_without_discovery` — absent both, `UnrecoverableAttempt`. |
| Is a non-authoritative discovery useless? | No. Only the negative answer needs authority. | `test_a_positive_discovery_is_usable_even_without_authority`. |
| Does a transport exception mean the work was refused? | No. Only `SubmissionRefused` establishes that; everything else holds the attempt in the crash window. | `test_indeterminate_submission_blocks_a_blind_resubmission`. |
| Does recovery require graph topology? | No. | `test_recovery_needs_no_knowledge_of_the_graph` — recovery succeeds from a bundle carrying no dependency information. |
| Can cancellation be known? | No, only intended and later reconciled. | `test_success_after_requested_cancellation_is_not_normalized`. |
| Can an immediate child ignore worker death during force interruption? | Linux subprocess callers can select `parent_death_signal=SIGKILL`; the default remains SIGTERM. The post-binding parent check handles owner death before signal installation. Detached descendants and the Python preexec hazard remain outside this claim. | `test_kill_binding_stops_a_command_that_ignores_termination`; pooled force integration is owned by Hedloom Run. |
| Does placement belong in result identity? | No. Queue, walltime, cores and host are excluded, so retuning resources never invalidates a result. | `test_placement_does_not_participate_in_identity`, and `test_retuning_the_resource_request_still_reuses_the_result` now that options actually reach the job. |
| Whose resource request is it? | The invocation's. One transport resolves each submission over its site defaults, so a cheap extraction and a large-memory point can share it. | `test_one_transport_serves_invocations_with_different_needs`; end to end through a real `bsub` argument list in `hedloom-run`'s `test_an_authored_resource_need_survives_all_the_way_to_the_submission`. |
| What happens to an option a transport cannot express? | It refuses before submission. Dropping a stated resource need would run the work under conditions nobody asked for, which is the silent-wrongness rule applied to placement. | `test_an_option_this_transport_cannot_express_is_refused`, `test_a_misspelled_option_does_not_silently_run_anywhere`. |
| Who arbitrates a licence for a scarce tool? | LSF. A declared `licences={"name": n}` becomes a `rusage` term on that job; nothing here counts tokens or waits for one, because the scheduler owns the count. | `test_a_declared_licence_becomes_a_request_on_that_job`. The site's resource *names* are a fact to ask for, not derive. |
| Can reuse return a result from different inputs? | No, once identity is content-addressed: changed inputs land on a different attempt. | `test_changed_inputs_do_not_reuse_the_old_result`. |
| May a failed result be reused? | A rerun normally takes the next try in the same record. An operator can explicitly accept inspected terminal evidence while the record has no active try. | `test_a_failure_is_not_reused_and_the_work_runs_again`, `test_an_accepted_failure_is_reused_afterwards`, `test_accepting_an_older_try_cannot_mask_an_active_try`. |
| Where does retry identity live? | A content-addressed record owns unbounded numbered tries. Allocation and its durable `try_started` event happen under the record claim before transport; job discovery, cancellation and watching use the try name. | `test_try_allocation.py`, `test_recovery_names.py`, `test_watch_keys.py`. |
| What happens to superseded results? | They are retained and nameable as stale, not overwritten. | `test_prior_results_are_named_as_superseded_not_discarded`. |
| How should the two units couple? | Through the Plan document, not the package. Neither imports the other. | `planned.py` reads plain data; `test_the_real_hedloom_flow_example_plan_derives` runs against a Plan Hedloom Flow actually produced. |
| Does staleness propagate transitively? | Yes. Editing one point reruns it and its reduction while siblings are reused. | `test_a_changed_config_invalidates_only_its_own_branch_and_downstream`, and the end-to-end example. |

The fourth row is the boundary result: because reconciliation reads no
topology, this unit has not absorbed graph scheduling authority, and the
architecture's rejection line 1 has not been crossed.

## Settled by user direction

- **Job lifetime is owner-bound.** Work must not outlive the caller that
  launched it. Detached execution is not wanted.
- **`bsub -J` and lookup by job name are available** at the target site.
- **Minimal local invocations must not pay for durability.** Recording is a
  declared property of work that leaves the process, not a tax on every call.
- **Interactive jobs are permitted at the target site**, so `bsub -I` is the
  direct mode.
- **Many similar jobs belong on a pooled `LSFCluster`**, not on many concurrent
  `-I` submissions.

Owner-bound lifetime is why the `attached` disposition and `UnrecoverableAttempt`
are **demoted rather than deleted**: they are correct only for a transport that
declares detached lifetime, and no such transport exists or is currently wanted.
They stay unreachable by default because the distinction they encode is what
makes an orphan-reaping path expressible if one is ever needed. "Resume"
therefore means rerunning from a clean environment without repeating results
whose inputs remain valid — reuse and staleness, not recovery.

## What can and cannot be reproduced without a farm

Splitting this honestly matters more than the totals, because "52 tests pass"
otherwise implies confidence the suite has not earned.

**Reproduced for real, locally:**

- The subprocess layer end to end, through a fake `bsub`/`bjobs`/`bkill` on
  PATH: argument construction, exit-status propagation, output capture,
  discovery, and cancellation all run the real `SubprocessRunner`.
- Our half of the owner-bound guarantee. `test_owner_bound.py` spawns a real
  child, `SIGKILL`s its owner, and asserts the child dies. This is genuine
  evidence about `PR_SET_PDEATHSIG`, and it covers the case a signal handler
  cannot and a lease could only bound.

**Not reproducible without LSF:**

- LSF's own interactive lifetime guarantee — that the job dies when the `bsub`
  client dies. This is IBM daemon behaviour, and the entire direct mode rests
  on it.
- Queue admission, scheduling, resource enforcement, and real `-W` termination.
- Whether the resource requirement we compose is *admitted*. Local tests fix
  the string we build — one `-R` holding whitespace-separated sections, with
  memory and licences in a single `rusage` — and can say nothing about whether
  the site parses it that way or knows those licence names.
  `lsf_preflight.py --licence <name>` submits one and reports.

There is no free LSF to run against. OpenLava was a CLI-compatible fork but is
unmaintained and legally clouded, so it is not a route we should take. A real
scheduler in a container (Slurm, where `srun` has the same client-bound shape as
`bsub -I`) could validate the *pattern* if the assumption ever looks doubtful;
it would be evidence by analogy, not about LSF.

`examples/lsf_preflight.py` closes the gap by deferring rather than pretending:
run it once on a submit host and it checks command availability, interactive
admission, `bjobs -J` lookup, and — the important one — whether a running job
actually disappears after its client is killed. If that check fails, the direct
mode's design premise is wrong and needs revisiting.

## Open

- **Owner-bound enforcement — lease rejected, three layers proposed.** A
  bespoke lease file was proposed and rejected: it reinvents, badly, what the
  ecosystem already solves. Surveyed alternatives:

  - *Existing control connection.* `dask-jobqueue` workers exit after
    `death_timeout` (default 60s) when the scheduler is unreachable, and
    `cluster.close()` `bkill`s the jobs. Parsl's high-throughput executor does
    the same with manager-to-interchange heartbeats, and treats heartbeat
    timeout — not direct termination by the executor — as the intended way
    workers go away at shutdown. Effectively a lease, but carried on a channel
    that must exist anyway. Only applies when the remote process is our own
    agent, so it covers pooled mode and not one-`bsub`-per-task. Parsl's
    recurring heartbeat defects (managers evicted for missed heartbeats,
    scale-down broken by an over-aggressive result heartbeat) are the strongest
    argument against hand-rolling this: the mechanism is fiddly even for
    projects whose core competence it is.
  - *Plain batch commands.* Parsl's `LSFProvider` is just `bsub` to submit,
    `bjobs` for status, `bkill` to cancel — the same three primitives assumed
    here, with no lease of its own.
  - *Trap and kill.* Nextflow and Snakemake submit detached and cancel on
    signal. Reported failure modes are consistent: cancelling the controller's
    own cluster job orphans its children, SIGTERM frequently never reaches the
    job, and a backgrounded controller leaks its subtree. Best effort only.
  - *Batch walltime.* `bsub -W` lets LSF bound the job itself. Coarse, but
    unconditional, and the only layer that survives the owner losing power.

  **Accepted (2026-08-03, user direction): `bsub -I`, and none of the above.**
  The site permits interactive jobs, so LSF itself binds job lifetime to the
  submitting client and no lease, heartbeat, signal-trap layer, or reaper is
  needed. An earlier objection — that `-I` loses its guarantee outside an
  interactive session — was wrong: `-I` needs no terminal, blocks, and behaves
  identically under a script. The manifesto's rule about authority not living
  in an interactive session was also mis-applied; `-I` is a transport, while
  intent and records stay in files.

  The one real gap is local, not LSF's: `-I` binds the job to the `bsub` client,
  which is our child. If this process is killed outright the child would be
  reparented and keep the job alive. Closed by keeping the child in our process
  group and setting `PR_SET_PDEATHSIG` on Linux. `-W` is still mandatory as the
  one bound that survives everything else failing.

  Known costs, accepted: one process and one connection per concurrent job, no
  requeue, and output streaming rather than landing in job output files. The
  first is why many jobs go to a pool instead.
- **Orphan reaping.** Mostly obviated by `-I`: a job should not survive its
  owner, so a `bjobs -J` match means something already went wrong.
  `LSFInteractiveTransport.discover(...)` reports such a leftover but nothing
  acts on it automatically, and nothing should until a destructive `bkill` path
  has its own failure injection.
- ~~**Pooled mode.**~~ **Delivered, and not in this unit.** Accepted for many
  similar invocations, where holding one process per job is the wrong shape.
  The implementation adopts `dask_jobqueue.LSFCluster` — whose `death_timeout`
  and close-time `bkill` already give owner-bound worker lifetime — and lives in
  `hedloom_run.pooled` as `kind = "lsf-pooled"`, because holding a second
  cluster open is a readiness concern rather than an attempt-record one. This
  unit's own `LSFPooledTransport` stays a **refusing boundary**, deliberately:
  it names the seam so a caller cannot reach a half-implementation here.

  What that leaves open is the lifetime difference. A pool's workers are batch
  jobs and are *not* owner-bound the way `bsub -I` is; `LSFCluster.close()` and
  the declared walltime are the only two things that stop them, and only the
  walltime survives the submit host dying without warning.
- ~~**Cross-plan reuse.**~~ **Answered 2026-09-05 (user direction): one shared
  record store, selected by the declared computation digest alone.** The
  earlier position included `plan_id` and `invocation_id` in the identity, so
  two plans doing identical work each computed it; that was recorded as
  deliberately conservative. It is now reversed. `attempt_identity` takes a
  computation digest and nothing else, and `execute(transport, bundle, *,
  durability, records_dir, work_dir)` takes no requester at all: a record has no
  owner, and none is recorded on it.

  The risk named in the old entry is real and is now accepted rather than
  avoided: an undeclared-input error reaches whoever declares the same work,
  not only the study that made it. What identity asserts is equal *declared*
  computational dependencies, under the author's existing responsibility to
  declare them faithfully — not semantic equivalence, source immutability, or
  determinism. An intentional independent repetition must declare a
  computational distinction, such as a seed or a repetition index; renaming a
  study or an authored key does not request a second execution.

  What this does **not** yet answer: two simultaneous requesters of one record
  are not coalesced — the claim refuses the loser by name rather than making it
  wait — and there is no way to find a record you kept no reference to. Both
  are open below.
- **Sharing a record between simultaneous requesters.** Open. Reuse selects
  existing evidence when a record is already published; while a record's claim
  is held, an equivalent request reaches that record and is refused. Waiting on
  a competing claim, coalescing equivalent requests in the scheduler, and
  cancellation/retry policy under sharing are deferred together with the
  nested-study redesign. Until then this prototype does not promise that every
  simultaneous equivalent requester receives a successful shared result.
  The containing Session now shares one Exec call across compatible active
  bound graphs using Run-owned execution handles. This does not change the
  record claim or add joining between independent Exec callers. Selection
  publication remains diagnostic; Run enforces dispatch replay refusal before
  calling Exec, rather than relying on a publication exception to stop execution.
- ~~**Who has used a record.**~~ **Closed as a question this unit answers,
  2026-09-05.** It was answered by creator attribution, which was wrong once
  records became shared: it named whichever requester arrived first and called
  that ownership. `hedloom check` inherited the defect outright — it resolved a
  shared result to its creator and judged currentness in that creator's
  history, so a record B was deliberately still using could be reported
  "behind" because A had moved on. Creator fields, `attempts_for`,
  `stale_attempts`, automatic `supersedes`, `lineage`, `latest/` and the
  `where`/`check`/`log` commands are removed rather than qualified.

  What replaces them is narrower and true: `ExecutionResult.record` and
  `.try_number` state the execution a call selected, and a caller keeps that
  reference. Two declarations are two records that coexist; which is "current"
  is a property of the plan a caller holds, so it is answered by comparing
  declarations. **Discovery — finding a record from a study, a run, or a date —
  does not exist**, and this unit is deliberately not growing a second
  study-history system to approximate it. Study/run history, multiple-requester
  pins, and operator discovery are separate work.
- ~~**Reuse depends on stable invocation IDs.**~~ **No longer true of reuse,
  2026-09-05.** Keyed calls have stable scoped IDs and unkeyed ones renumber
  when earlier work is inserted, which used to discard reuse silently because
  the invocation ID was in the identity. It is not any more: an upstream
  reference already normalizes to the producer's digest rather than its name,
  so renumbering or renaming an invocation leaves its record and everything
  downstream of it unchanged. Authored keys stay load-bearing for Plan topology
  and per-invocation reporting — `run[key]` — not for reuse and not for storage.
- **Verifying declared inputs.** Reuse trusts the author's declaration. Whether
  the unit should ever hash actual input files, rather than accept a supplied
  digest, is undecided — it would catch undeclared dependencies but requires
  owning address resolution, which belongs elsewhere.
- ~~**Who drives readiness.**~~ **Answered 2026-08-04 (user direction): Dask,
  via `hedloom_run.graph`.** One argument against it — that a blocking `bsub -I`
  would occupy a Dask worker slot — was retracted after measuring what
  `distributed.secede()` actually does; the register carries the retraction,
  the measurements, and what survives them.

  **Nothing in this unit changed, which is the point.** `hedloom-exec` imports no
  Dask, and the boundary result holds: reconciliation still reads no topology,
  so graph authority sits outside this unit no matter which kernel holds it.
  That neutrality is what made the adoption a driver change rather than a
  redesign, and it is what would make reversing it one too. Preserve it: a
  Dask import here would be the first thing to make the choice irreversible.
- **Retry policy.** The record mechanism allocates tries but does not decide how
  many are desirable, retain them selectively, or pin them. Those policies stay
  outside Phase 1.

## Would change our minds

- A workload that genuinely needs detached execution — an overnight sweep that
  should survive closing a laptop. That would reinstate the lifetime asymmetry
  for that mode only, and the demoted attach path exists so the change would be
  a transport capability rather than a redesign.
- A lease mechanism that cannot bound orphan lifetime under realistic network
  or filesystem failure. That would make owner-bound lifetime an unenforceable
  intent, and direct submission would need to be refused rather than trusted.
- Reconciliation needing to know which nodes were ready. That would mean the
  boundary is wrong and the engine question should be reopened.
- Result reuse proving unsound in practice because input identity cannot be
  captured honestly for long-running tool work. That would make rerun-everything the
  correct default and reduce the record to pure provenance.

## Journal-derived reuse

Layout 2 moved reuse decisions into the journal. Layout 3 places the format,
layout version, and record identity in the journal header. Readers validate
that line before reading the event sequence, which still starts at zero.
An empty claim publishes only the header, and tail repair preserves it.

Layout 4 commits the immutable try manifest, outcome, and automatic success
promotion together in one synchronized terminal event. Operator acceptance
promotes a specific terminal try after verifying its evidence and artifact
accessibility, and records the actor and reason. A torn terminal event leaves
the try submitted and recovery can poll its saved receipt. Recovery of a
missing submission receipt requires the transport and substrate recorded in
the intent before querying the scheduler.

Layout 5 claims the journal itself with a nonblocking exclusive `flock`.
Reading, appending, and repairing a claimed journal use one open descriptor.
The claimant checks that the journal path still identifies the locked file.
Unclaimed observers can read the
complete prefix with a diagnostic for a torn tail. A claimant validates that
prefix before truncating only the unfinished suffix. Malformed complete events
and sequence gaps refuse further action.

Layout 6 introduced the current journal path. Layout 7 retains `records_dir/<identity>.jsonl`. A creator
fsyncs the header in a same-directory temporary file, then publishes it
atomically with a hard link that preserves any existing journal. The claim
still uses `flock` on the journal itself. A shared record and work directory
holds the journal and its `<identity>-<try>/` workspaces side by side.

`read_manifest()` resolves the committed reuse candidate, and
`read_manifest(try_number)` reads the exact historical manifest.
`withdraw_reuse(try_number)` appends a permanent disqualification under the
claim. Withdrawing the current candidate clears reuse until another eligible
try is promoted. The next request can allocate a new try, and the original
manifest remains readable by number. An unavailable artifact requires
reconciliation or withdrawal before recomputation. Only layout 7 is supported.
Earlier layouts are refused without changing their files. Reuse eligibility is
a selection fact, distinct from the selected try’s terminal outcome and the
consumer’s disposition.

Evidence includes the interrupted publication, changed recovery scope, owned
artifact accessibility, and withdrawal regressions in the Exec test suite.
Cross-host NFS claim and visibility behavior still requires site validation.

## Runtime artifact identity (2026-09-06)

Adopted: ordinary operations may require fresh execution per submission, with a
durable observation identifier selecting a separate computation record. Tries
keep their retry/recovery meaning. Producer identity remains the default; owned or borrowed
files may request full-byte content identity, and filesystem outputs may carry
a canonical declared identity. Borrowed locations remain externally owned.

Exec finalizes each invocation after its input identities resolve, before launch.
Run owns that readiness and shares compatible ready invocations through its
existing owner table. Consumer history records candidate inputs; inputs_bound in
the actual try records used inputs before submit_intent. Reuse never rewrites the
old try. The current Plan schema 5 explicitly distinguishes delegated and Python
implementations. Earlier Plan and record formats require the matching checkout.

Evidence: Hedloom tests/test_runtime_identity.py covers moving local Git revisions,
content changes above 64 MiB, selected provenance, missing/invalid acquisition,
shared execution and borrowed ownership. The existing collector remains the only
reclamation mechanism. Its matching rules can evict a reusable try's workspace,
with durable withdrawal before deletion and confirmation after deletion.
