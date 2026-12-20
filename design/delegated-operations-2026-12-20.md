# Delegated operations and durable pauses

**Draft for review · 2026-12-20 · [Issue #76](https://github.com/smldis/hedloom/issues/76)**

Baseline [f83272f](https://github.com/smldis/hedloom/tree/f83272f25edd90cd6d3f01c69224a7a38362e5bb).
All interfaces, file formats and transitions below are proposals. The linked
sources describe the starting point.

## Recommendation

Use the existing try workspace on the Site's **shared NFS `work_dir`**.
The goal is for a resolver on a second host to read the request and submit
files while Hedloom is offline. The next live check or matching submission
can validate the answer. Only Exec can commit a result. Keep the static
Plan, ordinary reuse rules and per-Run history. Add no task store or always-on service.

Start with two examples of one mechanism. A review releases a specific input
revision. A measurement supplies a new result file with a value and units.
Both use explicit submission. The Study author declares the outputs and
validation rules. The same interface should serve a person, agent or service.

### Assumptions to check

| Question | Proposed default and limit |
| --- | --- |
| Who can write where? | Resolvers need read access to the request and write access to a submission directory. They need no journal access. Verify permissions on the actual export. A shared account provides no independent proof of who answered. |
| Which hosts coordinate? | Exercise a resolver and a Hedloom submitter on separate hosts first. Multiple resolvers do not imply multiple journal writers. Qualify multi-host journal access separately, including automated workers that use those roots. |
| Must all inputs be copied? | Snapshot small files for the first review. Allow stable, verifiable references only when their lifetime is protected. Account for the cost of large copies and keep the original try references. |
| What should continue? | Only consumers of delivered results become eligible. Live waiting can continue automatically. Offline submission has no launch authority. Keep manual launch available through separate submissions. |
| Does a valid answer end work? | The declared output contract decides whether an answer is ordinary data. A caller may stop a wait independently of what the answer says. Decide scoped stop reporting separately from the result format. |

## What should work first?

An operator reviews one document while an agent reviews another. Each can
finish with a text editor and a shared directory, even if the Python process
has exited. Each approval releases exactly the bytes reviewed. A third step
needs both results.

```text
prepare A → review A → process A ─┐
                                  ├→ compare
prepare B → review B → process B ─┘
```

Give the Study author one operation with declared inputs and outputs. A
**resolver** supplies the result. A **pause** is the observable wait for that
result. A **stop** ends a particular wait or a Run, with a reason. No extra
pause node is needed. A request can outlive every Run waiting for it.

For a single handoff, first consider ending a Study with exported files and
starting another after review. That works today and keeps the launch decision
with the caller. It leaves the caller to correlate revisions, share pending
reviews and coordinate the join. Those are the reasons to try delegated
operations. A blocking operation that polls a directory would tie up a worker
and complicate recovery. A ticket system would add another source of state.
Keep assignment, notifications, forms and ticket integration outside Hedloom.

## Authoring and inspection

Prefer a body-free constructor that produces an ordinary Flow operation.
Here is the proposed spelling for the review above. The three automated
operations are supplied by the Study author.

```python
DOCUMENT = artifact("document")

review = delegated(
    name="review",
    version="1",
    inputs={"draft": DOCUMENT},
    config={"criteria": parameter(str)},
    instructions="Check every heading against the supplied criteria.",
    response=approval(release={"approved": "draft"}),
    outputs={"approved": file("approved.txt", kind=DOCUMENT, identity="content")},
    execution="reuse",
)

@study
def pair():
    a = review.named("review-a")(prepare("A").draft, criteria="guide-v3")
    b = review.named("review-b")(prepare("B").draft, criteria="guide-v3")
    return {"report": compare(process(a.approved).out, process(b.approved).out).report}
```

`approval` declares a small response contract. On approval Hedloom copies
the frozen input into the declared output. Only the approved handle feeds
`process`. A separate wire from `prepare` to `process` would bypass the review.
The approved bytes come from the snapshot. For a measurement the resolver
supplies a file such as `{"value": 4.2, "unit": "s"}`. Validate the declared
unit and a finite number, then capture the file as a content-identified
output. Both operations can use the same request and commit path.

Keep `execution` for freshness. A placement policy such as
`policy=delegated()` could be overridden at a call site and placement is
excluded from identity. Encode semantic requirements such as the validator
and authorized role in the definition. Record the actual resolver as evidence.
Avoid a dummy Python body, an implicit local fallback and a user callback
that can schedule work.

Show the resolver requirement, criteria, response choices, outputs, freshness
and dependencies in the saved Plan and preview. Planning creates no requests.
Keep inherited Study placement defaults for automated work. Show a delegated
invocation as awaiting external input even in a Study with a default policy.
Reject a conflicting explicit placement override, unknown contract or invalid
release mapping during planning. Check Site capabilities during preparation
and input revisions as they become available. The graph stays static.

## Who owns each fact?

| Owner | Implementation boundary |
| --- | --- |
| [Flow](../flow/src/hedloom_flow/authoring.py) | Share operation construction and call validation. Serialize a versioned delegated definition, with the usual ports, keys and execution mode. |
| [Exec planning](../exec/src/hedloom_exec/planned.py) and [reuse](../exec/src/hedloom_exec/reuse.py) | Carry the declaration through preparation and finalize identity from bound inputs. Keep one selector for reusable evidence, pending work and new tries. |
| [Exec journal](../exec/src/hedloom_exec/journal.py) and [artifacts](../exec/src/hedloom_exec/artifacts.py) | Own the request, workspace, validation, terminal manifest, selection and retention. Keep Exec independent of Flow, the façade and Dask. |
| [Run controller](../run/src/hedloom_run/controller.py) and [execution handles](../run/src/hedloom_run/execution.py) | Bind consumers, admit work, observe pending requests and deliver outputs through normal readiness rules. |
| [Runtime](../src/hedloom/runtime.py), [history](../src/hedloom/history.py) and [discovery](../src/hedloom/discovery.py) | Expose waits, outcomes and provenance. Offer resolver helpers over the same files. Keep consumer names and Run history out of computation identity. |

### Selection before publication

1. Finalize the normal bundle. Use a reserved delegated implementation tag
   and canonical fingerprint covering the protocol semantics, instructions,
   validator, allowed decisions and release mapping. Include ordinary version,
   config, output declarations and selected input identities. Exclude template
   layout, delivery channel, workspace, request ID and actual resolver name.
   Include any required authority or validity conditions in the contract.
2. For exact review, declare what constitutes a revision. For this example
   use a content-identified output from `prepare` and include the criteria
   revision in config. If approval applies to a particular issuance even
   with equal bytes, also declare that issuance. Include referenced files
   explicitly. An unversioned label for a changing guide is insufficient.
   [Site source fingerprints](../run/src/hedloom_run/site.py) fall back to
   size and mtime above 64 MiB. For exact review of a direct source, bind a
   full content digest **before selection** or refuse that mode with guidance
   to supply a content-identified file. A digest added after a reuse hit
   cannot correct it. Verify snapshot bytes against the bound digest.
3. For `reuse`, check for an eligible successful review first. Accessibility
   alone cannot prove that a shared file still contains the approved bytes.
   Verify the output against its recorded digest before delivery and require
   stable storage while it is in use. On mismatch report the integrity problem
   and withhold the release. Where no result is eligible under normal rules,
   attach to a matching open request or allocate one try
   under the record claim. Two matching consumers can share one request.
   Record the selected try even when it came from another Study. Reusing the
   producer alone grants no approval.
4. For `each_submission`, preserve the existing durable observation ID in
   `finalize_invocation`. A new submission gets a new request even for identical
   inputs. An inspector can reopen the exact old request by ID and record its
   response as evidence. A disconnected fresh request must remain discoverable
   by its exact ID for explicit reconciliation or withdrawal, even though no
   later submission will select it. Recovering the original Run after process
   loss would require restoring consumer links and the observation ID. Defer
   that capability. Never substitute an old answer for a fresh obligation.

A later try of the same computation can receive a different answer. For the
first slice use content identity on the released file. A fresh review still
takes place even if identical approved bytes let downstream processing reuse
work. If the decision itself matters downstream, expose it as an explicit
input with its own identity. Before supporting arbitrary returned measurements,
prove that a changed answer under the same record invalidates dependents.
Producer identity alone cannot guarantee this. A content-identified JSON file
is a small first option for measurements.

## The exchange in one try workspace

Follow the recorded workspace, including after a Site changes its work root.
An inaccessible workspace is a diagnostic. Do not silently relocate it.
Keep ownership markers. Use paths relative to the request directory in
resolver files so the export can be mounted at a different prefix there.
Hedloom processes still need access to the paths recorded for their work.

```text
<work_dir>/<record>-<try>/
  README.md                 instructions and how to publish
  request.json              immutable request, published last during setup
  inputs/draft.txt          frozen bytes
  response.template.json    prefilled request ID and empty decision
  submissions/
    <submission-id>/        one new directory per answer or correction
      outputs/              optional submitted payloads
      response.json         resolver publishes this last
  approved.txt              Exec publishes the approved copy
```

Generate both views from one declaration. For example, an abbreviated
request and the corresponding completed response might read as follows.

```json
{
  "schema": 1,
  "request_id": "review-42",
  "record": "<record>",
  "try": 0,
  "operation": "review",
  "criteria": "guide-v3",
  "instructions": "Check every heading against the supplied criteria.",
  "inputs": {"draft": {"path": "inputs/draft.txt", "identity": "blake2b-256:<digest>"}},
  "response": {"decision": ["approve", "changes_requested", "reject"], "comment": "string"},
  "release_on_approval": {"approved": "draft"}
}
```

```json
{"request_id": "review-42", "decision": "approve", "comment": "All headings match."}
```

This example includes the proposed alternatives for a full review. Advertise
only decisions with defined handling. A person reads the README and fills
in a copy of the prefilled template. An agent reads the JSON and writes the
same response. Neither needs Python or Hedloom.

Use a separate directory per submission inside the try so that a resolver
cannot accidentally replace another answer or a correction. For example,
create `submissions/review-42-1/` exclusively, choosing a new suffix on
collision. Finish and close any payloads there first. Include relative paths,
lengths and digests for declared files. Save `answer.tmp`, close it and
publish it as `response.json` in that directory. The generated README should
give the exact steps for the verified filesystem. A draft has no effect.

This refines the single `response.json` in [#76](https://github.com/smldis/hedloom/issues/76).
A shared filename would require safely clearing rejected submissions while
other writers may still be publishing. Separate candidates avoid that race.
The journal still selects one result. Directory names and timestamps have no
authority over which answer wins.

Optional conveniences should use the same validation and publication path.

| Task | Proposed CLI | Proposed Python |
| --- | --- | --- |
| Find waits | `hedloom requests --json` | `requests(site)` |
| Inspect one | `hedloom requests show <id>` | `request(site, id)` |
| Submit | `hedloom resolve <id>` or `hedloom resolve <id> --from answer.json` | `resolve(site, id, answer)` |

For journal-backed inspection use an authorized Site and exact request ID.
List the workspace, revision, status, last validation problem and linked
consumers where known. Derive the list from journals. An incomplete Run
or a directory scan alone cannot establish an open request.
Report “submitted” until the journal confirms
resolution. A Study maker can add an editor or issue tracker using this
contract. A file-only resolver can use a supplied workspace path without
listing journals or running `hedloom resolve`.

## State, admission and shutdown

Track two lifetimes. The journal owns the request. Each Run owns its wait
and any work it has already admitted. The following labels describe proposed
transitions, without prescribing enum names.

| Event | Request in Exec | Effect on a consumer |
| --- | --- | --- |
| Eligible result selected | Already successful | Deliver the recorded outputs as reused. |
| Inputs ready and no eligible result | Preparing, then pending | Show the wait with its exact request reference. Independent work continues. |
| Missing, stale or malformed answer | Pending with diagnostic | Permit correction. Release nothing. |
| Valid result satisfying the contract | Succeeded once with manifest | Deliver the declared outputs, then reconsider ready dependents. |
| Release contract receives changes requested or rejection | Closed with decision and reason, ineligible for reuse | End this dependency without an approved output. Leave independent work eligible. |
| Consumer stops | Unchanged | Withdraw that consumer. Preserve other consumers and completed evidence. |
| Authorized request withdrawal | Closed without approval | End all waits for this request. Refuse late responses. |
| Infrastructure or delivery failure | Preserve actual try evidence | Use existing error reporting and failure policy. Never manufacture an output. |

### Separate a decision from stopping

A review can return a verdict file containing `reject` successfully when
the Study asks for a verdict. A normal consumer of that file can run. In
the example above the output is an **approved document**. A negative decision
cannot produce it. Keep the finding with its reason and block only consumers
that require the missing release. A malformed response remains correctable.

Distinguish three actions.

- **Stop waiting here.** A proposed invocation-level action ends this
  consumer's wait and blocks its descendants that need the missing output.
  Other consumers and independent branches remain eligible.
- **Stop this Run.** Existing `Run.stop()` withdraws this Run across its graph.
  Preserve already entered work under the existing drain and force rules.
  Neither kind of consumer stop invalidates a shared request.
- **Withdraw the request.** An authorized operator closes this exact request
  under the same claim as resolution, with actor and reason. All attached
  consumers observe that closure. Report the scope before applying it.
  Check the request ID under claim, never infer abandonment from an old
  timestamp or incomplete history. A late submission cannot revive it.

Prefer a structured reason on the affected wait and any blocked descendants.
A valid finding, administrative withdrawal and execution failure must remain
distinguishable. A stop may satisfy the inquiry. Only the caller decides
acceptance. [Issue #75](https://github.com/smldis/hedloom/issues/75) covers
broader stop semantics.

**Open decision.** A distinct terminal `stopped` try and partial Run report
could represent a closed review with no release. This would touch journal
folding, promotion, history, reporting and retention. First check whether
existing blocked outcomes plus a recorded decision suffice at the consumer
boundary. A consumer-only stop must never make the try terminal. Keep manual
promotion from supplying absent outputs. Until a safe non-release path exists,
offer a verdict file followed by caller-level planning for negative decisions
and only advertise supported choices in release contracts. Do not silently
translate a valid finding into a failure or a whole-Run stop.

### Run integration

- In `Controller._prepare_item`, finalize identity before selection. Extract
  input resolution and evidence capture from [`build_bundle`](../run/src/hedloom_run/binding.py),
  which currently also requires a chosen transport. Share that logic with
  delegated preparation and bypass transport selection for this invocation.
  Preserve durable consumer binding before entry. Use the existing handle
  gate to serialize stop against entry into request setup. Finish that step
  even if a stop races after entry. Keep the durable request separate from
  an active worker handle.
- In `_drive`, route delegated work before placement admission. Run short
  storage operations in the bounded offload lane. A pending request occupies
  no Dask task, placement slot, licence, preparation slot or journal claim.
  Keep waits outside the current per-Run limit on active and pending
  work. With one worker, counting the first wait against that limit would
  prevent the second review from opening. Include waits in completion and
  withdrawal bookkeeping so a Run cannot finish early. A live controller can
  check distinct requests in bounded batches with backoff. Wake on stop too.
- Preserve the exact pending reference separately from the immutable selection
  and final disposition. On commit use ordinary output delivery and dependency
  checks. Serialize delivery and withdrawal in the controller. Check that the
  consumer is still attached before releasing successors. A stopped consumer
  cannot be revived by late evidence. Already entered work drains under the
  [usual Run rules](../docs/guide/running.md). This adds no global cutoff.
- Separate a valid non-release from the generic non-success path in
  `Controller._save` before enabling negative decisions. Today that path
  can stop all remaining work. Carry the cause through `_drive` so a blocked
  descendant of a stopped review cannot trigger failure withdrawal either.
  Test both values of `stop_on_failure`. Preserve actual failures and
  delivery errors.

### Live versus offline

Use automatic continuation while a caller deliberately keeps a Runtime
waiting. A committed result makes the ordinary static successors eligible.
Offline publication launches nothing. A caller controls the next launch by
submitting again. Avoid a daemon or a second scheduling policy.

Expose pending request references on the Run snapshot and in history.
Keep the [blocking convenience](../src/hedloom/runtime.py) usable for callers
that want to wait. It already calls `Runtime.submit` and waits for completion.
A normal context exit drains, so either path can wait indefinitely. Document
that behavior, surface request references as they become available through
progress reporting and support inspection from another process.

For deliberate offline work use `Runtime.submit`, wait until the desired
requests are durable, then stop that Run and let entered work drain before
closing. This also withdraws unrelated unentered work in that Run. Let
independent work finish first if it matters. A later convenience could return
when only external waits remain. It would need to define how to close the
consumer and report missing results without changing ordinary completion.

Keep a request open when its last consumer leaves so the resolver can finish
offline. List age, known links and storage cost for explicit cleanup. After
a crash, leave incomplete history visible. On resubmission with `reuse`,
reconcile a matching pending try before allocating another. A new Run has new
history. A stopped Run stays stopped. After a successful commit use ordinary
selection. Fresh invocations follow the observation rule above.

## Shared storage, publication and recovery

### Qualify each storage root separately

[Site](../docs/guide/sites.md) configures independent paths. `records_dir`
defaults to `work_dir` when omitted. Inspect the resolved paths and the mounts
seen by each participating process. Do not assume a local journal, an NFS
version, identical mount options or distinct service accounts.

| Root | What must hold |
| --- | --- |
| `work_dir` | Resolvers can read complete requests, create private candidates and publish finished responses across hosts. Verify visibility, permissions, workspace ownership and pruning locks. |
| `records_dir` | Exec can exclude competing writers, reread committed events and recover interrupted writes. Resolver file submission never claims or appends to the journal. |
| `runs_dir` | Hedloom can persist consumer bindings, admission and history. Check the [execution handle](../run/src/hedloom_run/execution.py) gate and history allocation wherever shared. Resolvers can work without this root. |

The [attempt claim protocol](../docs/internals/attempt-claim-protocol.md)
uses a nonblocking exclusive `flock` on the journal. The
[existing NFS guidance](../docs/guide/first-farm-run.md) reports local
process tests and leaves cross-host exclusion unverified. If multiple hosts
can write a record, qualify that configuration before relying on one winner.
Include ordinary workers, controllers and maintenance tools in this check.
Reject known unsafe combinations such as host-local journal locks with
multi-host writers. A mount-option check alone cannot establish safety.
If exclusion or ownership is uncertain, halt mutation and surface the
uncertainty. A single authorized writer host is an option only if enforced
across all writers. This does not require moving the shared workspace.

### Who can submit?

Give resolvers read access to the request and inputs and write access to
their submissions. Keep the parent, journal and accepted evidence protected.
Check effective permissions from both hosts, including any inherited ACLs,
user mapping and shared accounts. If all processes run as the same user,
document the cooperative trust assumption. Directory layout alone cannot
prevent that user from editing evidence. Record the observed principal when
verifiable, the asserted name separately, channel, receipt time, reason,
revision and response digest. A file owner or typed name cannot establish
who approved. Refuse stronger attribution requirements without an appropriate
authenticated adapter. Access to an export alone conveys no approval authority.

### Publish and reconcile

1. **Open.** Reserve the try under the record claim. Persist its unique
   request ID, exact inputs and contract. Stage verified inputs while protected
   from pruning. Flush the files, persist a pending event with the request
   digest and publish `request.json` last. Complete interrupted setup under
   the same ID. Refuse release if the bound bytes cannot be recovered.
   Drop the record claim before waiting. A conflicting claim calls for a
   later read, never a competing try.
2. **Submit.** Use a unique candidate directory as above. On a qualified
   export, one possible publication step inside that directory is
   `ln answer.tmp response.json` followed by removing the temporary name
   after confirmed success. Never edit either name after publication.
   Test same-filesystem, no-replacement publication on the actual mount.
   If a timeout obscures success, reopen the exact candidate and compare
   its ID and bytes before retrying. Do not overwrite or assume failure.
   Close files and use the storage system's supported durability operations.
   Atomic visibility alone gives no guarantee against server power loss.
3. **Observe.** Poll active requests in bounded batches. Reopen files and
   rescan on later passes. Another client may temporarily see a response
   before its payloads, or a stale directory listing. Keep incomplete
   candidates pending and diagnose persistent problems. Retry transient
   reads with backoff. Do not infer rejection, withdrawal or a need for a
   new try from a missing file, client clock, mtime or absent watch event.
4. **Validate.** Copy a complete candidate to protected staging, checking
   path containment, permitted file types, exact declared outputs, lengths
   and digests. Reject symbolic links and path traversal. Validate the
   captured bytes, request ID, revision, schema, authority and decision.
   Recheck the approved input against its digest before release. Leave a
   bounded diagnostic for each distinct invalid answer. A correction uses
   a new submission ID. Never edit someone else's response.
5. **Commit.** Under the claim, reread the current try and verify the
   pending request and contract again. The first valid candidate committed
   wins. Prepare the final artifacts from protected bytes, record their
   identities and publish the terminal manifest once with the exact request,
   submission and response digest. Serialize withdrawal the same way.
   A crash before commit requires reconciling staged bytes against their
   candidate before retrying. A crash or lost acknowledgement after commit
   requires rereading the journal. Treat matching repeats idempotently and
   report conflicts. If the journal is uncertain, withhold delivery. A single
   committed decision does not guarantee exactly-once downstream side effects.
6. **Retain.** Preserve unfinished tries and use the existing
   [prune checks](../docs/guide/retention.md). A live façade Run holds shared
   locks on the storage roots, so a long wait can prevent unrelated cleanup.
   An offline request cannot rely on those locks. Keep small input snapshots
   in its protected workspace. For references, first establish durable
   protection for the exact upstream try or externally guaranteed immutable
   storage. Do not depend on a borrowed pathname surviving cleanup. Once
   terminal, use ordinary retention and pins. Preserve resolution metadata
   after removal and report inaccessible artifacts. A late file in a removed
   or recreated directory is never a new request.

Keep the resolver-facing format versioned. Plan readers must refuse unsupported
delegated definitions before dispatch. History readers need a deliberate
schema decision for new events and partial outcomes. Test old ordinary Plans,
journals and histories against the chosen compatibility rules. Link source
Run and invocation to execution handle, record, try and request via consumer
history. Show the original resolution when another Run reuses it. Avoid
embedding mutable lists of consumers in shared record identity.

## Implementation sequence and acceptance checks

Each increment should include its tests. Keep unfinished capabilities out of
public authoring until their execution and recovery paths work together.

1. **Exercise the exchange in Exec.** Run fast local tests and the two-host
   storage checks below on the target NFS configuration. Use the review and
   measurement cases. Cover select, open, attach, reconcile, withdraw, prune
   and replay. Inject crashes during setup, before and after commit. Race two
   publishers, two observers and withdrawal. Assert one immutable decision,
   no acceptance of stale try IDs and no stranded claim. Exercise partial
   files, bad authority, missing inputs, invalid answers and correction.
2. **Wire a vertical slice.** Add Flow round trips, summary and identity tests,
   then controller and façade integration. Extend
   [controller tests](../run/tests/test_async_controller.py) and
   [Runtime tests](../tests/test_async_runtime.py). With one worker and two
   requests pending, run unrelated work. Stop during binding and after entry.
   Attach two Runs, stop one and verify the other receives exactly one result.
   Test clean shutdown, process loss, offline response and resubmission.
   Repeat the two-host checks with the integrated controller before claiming
   support for that Site.
3. **Make it usable without a tracker.** Generate the README and template,
   expose request discovery, diagnostics and the optional helpers. Compare
   direct files, CLI and Python for equivalent validation and decision
   evidence. Verify consumer-specific history, resolver attribution limits,
   changed criteria, revised bytes, fresh requests and downstream reuse.
   Document the supported slice and update affected unit contracts on adoption.
4. **Extend only with evidence.** Settle the non-release outcome and scoped
   stop before advertising rejection or changes requested. Exercise both
   failure policies, joins, missing exports and unrelated entered work.
   Defer generic validators, scalar identity modes, request expiry and
   same-submission recovery until a concrete use case requires them.

### Two-host NFS acceptance checks

Run in isolated test directories on the intended mounts, with no farm jobs.
Record the hosts, effective users, export, client versions and mount options
per root, operations attempted and observations. These checks are planned.
Local tests and simulated delays provide no evidence of cross-host exclusion.

1. Publish on host A. Have host B open the request from its mount, submit
   a file while A is offline and verify that a matching resubmission on A
   reconciles the original try. Repeat live with a cold and a primed directory
   cache. Verify eventual visibility and zero release of incomplete bytes.
2. Race two resolvers, including a correction and a duplicate after an
   ambiguous publish. Simulate missing payloads and delayed listings.
   Expect one committed decision and traceable conflicts. Confirm resolver
   access cannot modify protected evidence under the declared trust model.
3. Exercise every shared lock domain. Where two hosts can write journals,
   contend on the actual journal descriptor in both directions. Check that
   the loser cannot append, that the next holder sees the committed prefix
   and that a crash and retry cannot duplicate a terminal event. Race
   withdrawal against commit and stop against admission. Verify shared
   execution gates and history links where applicable. A broken or
   inconclusive lock test blocks a multi-writer support claim.
4. Try pruning during live waiting, after shutdown with a pending request
   and after resolution. Verify both snapshot survival and ordinary terminal
   cleanup. Run with records colocated and separate where those layouts are
   supported. Record untested layouts and fault conditions explicitly.
5. Change bytes while preserving size and mtime, including a source above
   64 MiB. Verify exact review changes identity or refuses before reuse.
   Try the same revision with changed criteria and a changed measurement
   under a later try. Inspect downstream selections as well as request counts.

### Walkthrough to accept the design

1. Submit the pair with two distinct inputs. Expect two pending requests and
   zero processing calls. Stop the Run and close Python. Have the operator
   publish A's approval offline. No work starts.
2. Submit the same Study again. A reconciles its original try and runs once.
   B keeps its original request. The agent publishes B's approval while the
   Runtime is live. B runs once and comparison runs once. Inspect both
   consumer histories and the two exact decision records.
3. Submit unchanged and expect zero new requests. Edit only B and expect
   one. Change the criteria for both and expect two. Repeat with fresh
   execution and expect two per submission, even on equal bytes.
4. With non-release support, request changes to B while A runs. Preserve
   A's work and the finding for B. No B processing or comparison may start.
   The report must explain every unavailable export. The caller can accept
   what was learned, revise B or start a separate Study.
