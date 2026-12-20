# Delegated operations and durable pauses

**Draft for review · 2026-12-20 · [Issue #76](https://github.com/smldis/hedloom/issues/76)**

Baseline [f83272f](https://github.com/smldis/hedloom/tree/f83272f25edd90cd6d3f01c69224a7a38362e5bb).
All interfaces, file formats and transitions below are proposals. The linked
sources describe the starting point.

## Recommended first slice

Start with approval of one frozen file on a trusted local filesystem. Use
the existing computation record, a durable request per try and a file response.
Let a waiting Runtime continue eligible work automatically. After shutdown,
let the caller resubmit. Keep a request open when its last consumer stops.

Review three choices before implementation. Is the extra authoring constructor
worth keeping placement independent? Is explicit withdrawal sufficient to
manage abandoned requests? Should a review that requests changes end only its
branch with a new outcome, or should the first version leave that decision to
a caller between Studies?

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
The resolver cannot substitute another document. A later measurement contract
could instead require a finite number and an exact unit, or a named file.

Keep `execution` for freshness. A placement policy such as
`policy=delegated()` could be overridden at a call site and placement is
excluded from identity. Changing who supplies a result and how it is checked
changes the computation. Encode the contract in the operation definition.
Avoid a dummy Python body, an implicit local fallback and a user callback
that can schedule work.

Show the resolver requirement, criteria, response choices, outputs, freshness
and dependencies in the saved Plan and preview. Planning creates no requests.
Reject unknown contracts, incompatible release mappings, placement overrides
and unsupported output modes before spending work. The graph stays static.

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
2. For exact review, require a content-identified file or a fingerprinted
   source. Verify the snapshot against that identity. Refuse a mutable path
   with only a producer promise for this contract. A new review policy or
   revised input changes identity even if the filename stays the same.
3. For `reuse`, select an eligible successful review with accessible outputs
   first. Otherwise attach to a matching open request, or allocate one try
   under the record claim. Two matching consumers can share one request.
   Record the selected try even when it came from another Study. Reusing the
   producer alone grants no approval.
4. For `each_submission`, preserve the existing durable observation ID in
   `finalize_invocation`. A new submission gets a new request even for identical
   inputs. An inspector can reopen the exact old request by ID and record its
   response. Continuing that original submission after process loss would
   require restoring its consumer links and observation ID. Defer that capability.
   Never substitute an old answer for a fresh obligation.

A later try of the same computation can receive a different answer. For the
first slice use content identity on the released file. A fresh review still
takes place even if identical approved bytes let downstream processing reuse
work. If the decision itself matters downstream, expose it as an explicit
input with its own identity. Before supporting arbitrary returned measurements,
prove that a changed answer under the same record invalidates dependents.
Producer identity alone cannot guarantee this. A content-identified JSON file
is a small first option for measurements.

## The exchange in one try workspace

Use the recorded workspace, including when a Site has moved its work root.
Keep existing ownership markers. The layout below omits internal metadata.

```text
<work_dir>/<record>-<try>/
  README.md                 instructions and how to publish
  request.json              immutable request, published last during setup
  inputs/draft.txt          frozen bytes
  response.template.json    prefilled request ID and empty decision
  outputs/                  resolver staging for contracts that need files
  response.json             resolver publishes this last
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
  "inputs": {"draft": {"path": "inputs/draft.txt", "sha256": "<digest>"}},
  "response": {"decision": ["approve", "changes_requested", "reject"], "comment": "string"},
  "release_on_approval": {"approved": "draft"}
}
```

```json
{"request_id": "review-42", "decision": "approve", "comment": "All headings match."}
```

The example shows the full review contract. An approval-only pilot would
list only `approve` and support explicit withdrawal separately.

A person reads the README, fills in a copy of the template and publishes
it. An agent reads the JSON and writes the same response. Neither needs
Python or Hedloom. For future file submissions, finish uniquely named payloads
first and include their relative paths, lengths and digests in the response.
Writing an output or saving a draft has no scheduling effect.

For example, after saving `answer.tmp` in the try directory, a local
operator can use `ln answer.tmp response.json` on a filesystem that supports
hard links. On success remove the temporary name and leave the published
file untouched. See the durability and trust limits below.

Optional conveniences should use the same validation and publication path.

| Task | Proposed CLI | Proposed Python |
| --- | --- | --- |
| Find waits | `hedloom requests --json` | `requests(site)` |
| Inspect one | `hedloom requests show <id>` | `request(site, id)` |
| Submit | `hedloom resolve <id>` or `hedloom resolve <id> --from answer.json` | `resolve(site, id, answer)` |

Use the selected Site and exact request ID. List the workspace, revision,
status, last validation problem and linked consumers where known. Derive
the list from journals. An incomplete Run or a directory scan alone cannot
establish an open request. Report “submitted” until the journal confirms
resolution. A Study maker can add an editor or issue tracker using this
contract. Running `hedloom resolve` after publishing a file is unnecessary.

## State, admission and shutdown

Track two lifetimes. The journal owns the request. Each Run owns its wait
and any work it has already admitted. The following labels describe proposed
transitions, without prescribing enum names.

| Event | Request in Exec | Effect on a consumer |
| --- | --- | --- |
| Eligible result selected | Already successful | Deliver the recorded outputs as reused. |
| Inputs ready and no eligible result | Preparing, then pending | Show the wait with its exact request reference. Independent work continues. |
| Missing, stale or malformed answer | Pending with diagnostic | Permit correction. Release nothing. |
| Valid approval | Succeeded once with manifest | Deliver the output, then reconsider ready dependents. |
| Valid request for changes or rejection | Closed with decision and reason, ineligible for reuse | End this dependency without an approved output. Leave independent work eligible. |
| Consumer stops | Unchanged | Withdraw that consumer. Preserve other consumers and completed evidence. |
| Authorized request withdrawal | Closed without approval | End all waits for this request. Refuse late responses. |
| Infrastructure or delivery failure | Preserve actual try evidence | Use existing error reporting and failure policy. Never manufacture an output. |

For the approval-only pilot, permit an operator to withdraw an abandoned
request under the claim, recording who did so and why. Use the existing
cancelled outcome for this administrative action only. Refuse withdrawal
while live consumers would need a scoped outcome until that path is supported.
If liveness cannot be established reliably, require an exclusive maintenance
window for this action. A cancelled request cannot supply an approved output.

**Decision for review.** Represent a valid non-release as a distinct terminal
`stopped` outcome for a delegated try. Record the decision separately from the
reason for stopping. Propagate blocked dependencies transitively, allow
unaffected branches to finish and report a partial Run with unavailable
exports. A real failure remains visible and follows `stop_on_failure`.
An explicit whole-Run stop retains `STOPPED`. This requires decisions in the
journal fold, reuse promotion rules, Run report, history and retention.
In particular, manual reuse promotion must never turn a missing release into
approval. If that wider change is premature, ship an approval-only pilot and
keep the other decisions out of its advertised schema until supported.
[Issue #75](https://github.com/smldis/hedloom/issues/75) covers broader stop
semantics. No generic conditional graph, branch-selection callback or automatic
replanning is required here.

A proposed local stop of one waiting invocation ends only its wait. Preserve
its history and the request for other Runs. A resolver decision on a shared
request applies to everyone using that exact decision. Include the intended
scope in the inputs or request fresh execution if this sharing is inappropriate.
A stop can be a satisfactory end to an inquiry. Only the caller judges that.

### Run integration

- In `Controller._prepare_item`, finalize identity and bind inputs as usual.
  Split delegated preparation before transport selection. Preserve durable
  consumer binding before entry. Use the existing handle gate to serialize
  stop against entry into the short request-opening step. Finish that step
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

For the first slice expose pending request references on the Run snapshot
and in history. An operator can call `run.stop()` before leaving the Runtime
context, then let entered work drain. This stops **all** remaining work for
that Run. To keep independent work, wait for it to finish first. A normal
context exit currently drains, so it could otherwise wait indefinitely.
Initially refuse delegated Plans in blocking `run_study` with guidance to
use `Runtime.submit` so a caller can inspect waits and stop cleanly. Decide whether a later “return when only requests remain”
mode earns its additional lifecycle behavior.

By default keep an orphaned request open until resolution or explicit
withdrawal. List its age and known consumers so an operator can retire it.
After a crash, missing history remains incomplete. On resubmission with
`reuse`, reconcile the exact pending try before allocating another. A new
Run gets new history. An old stopped Run stays stopped. After a successful
commit, normal selection handles recovery. A newly submitted fresh invocation
always follows the observation rule above.

## Publication, trust and recovery

Start on a trusted local filesystem. Permit submission only where the Site
authorizes writers through filesystem permissions. Keep the journal and
accepted evidence under Hedloom's control. Record the observed submitting
principal when verifiable, the asserted name separately, the channel, receipt
time, decision, comment, revision and response digest. A copied file may
identify only the copying account. Refuse contracts requiring stronger
individual attribution until an authenticated adapter is available. Do not
infer authority from a JSON field. Do not claim cross-host locking guarantees.

1. **Open.** Under the record claim reserve the try and persist its unique
   request ID, bound inputs and contract. Snapshot inputs into the owned
   workspace while protected from pruning. Flush the files and persist a
   pending event with the request digest. Publish the ready request atomically.
   Recovery completes interrupted setup with the same ID. If the bytes cannot
   be verified, expose the problem and refuse release. Drop the claim before
   waiting. A conflicting claim is a reason to reread later, never to fork a try.
2. **Submit.** Write and flush a temporary file on the same filesystem.
   Publish `response.json` atomically **without replacement**, for example by
   linking the finished file to the absent final name. Helpers also sync the directory. A manual link alone gives atomic
   visibility without a guarantee against power loss.
   Show the exact local command in the generated README. A second writer
   sees a conflict. An ordinary overwriting rename cannot enforce this rule.
3. **Validate.** A live check or later reconciliation takes the record claim,
   folds the current try and verifies the request ID, revision, schema,
   authority, permitted decision and exact outputs. Reject path traversal, symbolic
   links, undeclared outputs and changed payloads. Validate a private
   copy of submitted bytes. Record a bounded diagnostic for an invalid
   submission, archive that candidate and free the submission name for
   correction. Deduplicate repeated observations of the same invalid candidate.
4. **Commit.** Serialize withdrawal and terminal publication under the same
   claim. Freeze accepted evidence in an Exec-owned location, capture declared
   outputs, flush them and publish the terminal manifest once. Include the
   request ID and response digest. The journal decides the winner. Ignore
   identical repeats and report conflicting late submissions. Never deliver
   from the writable staging area. A crash before commit permits revalidation
   of the same candidate. A crash after commit permits redelivery from the
   selected try without a second decision.
5. **Retain.** Exclude pending workspaces from survey and recheck under claim
   at apply time. Start with snapshots so pruning the producer cannot destroy
   an outstanding review. Protect bound inputs throughout setup and recovery.
   Once terminal, apply ordinary [retention](../docs/guide/retention.md)
   and pin rules. Preserve decision metadata after workspace removal. Report
   inaccessible artifacts honestly. Approval does not pin anything.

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

1. **Prove the exchange in Exec.** Use a temporary local store and one
   approval contract. Cover select, open, attach, reconcile, withdraw, prune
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
   Test clean shutdown, process loss, offline response and a second submission.
3. **Make it usable without a tracker.** Generate the README and template,
   expose request discovery, diagnostics and the optional helpers. Compare
   direct files, CLI and Python for equivalent validation and decision
   evidence. Verify consumer-specific history, resolver attribution limits,
   changed criteria, revised bytes, fresh requests and downstream reuse.
   Document the supported slice and update affected unit contracts on adoption.
4. **Extend only with evidence.** Settle the non-release outcome and scoped
   stop before advertising rejection or changes requested. Exercise both
   failure policies, joins, missing exports and unrelated entered work.
   Try one measurement file with units before adding generic validators,
   scalar identity modes, request expiry or same-submission recovery.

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
