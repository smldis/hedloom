# Delegated operations and explicit result submission

**Draft for review · 2026-12-20 · [Issue #76](https://github.com/smldis/hedloom/issues/76)**

Baseline [f83272f](https://github.com/smldis/hedloom/tree/f83272f25edd90cd6d3f01c69224a7a38362e5bb).

## Scope of this review

Focus first on offline submission, independent progress and reuse across Runs.

| Status | What it covers |
| --- | --- |
| Existing Hedloom | Computation records, numbered tries, the try workspace, the journal, ordinary reuse and `Run.stop()`. |
| Proposed behavior | [Declare a delegated operation](#authoring-and-inspection), wait for explicit submission, validate the result and [deliver it to eligible consumers](#state-admission-and-shutdown). |
| Illustrative examples | [Workspace contents and JSON](#example-workspace-and-files), field names, example IDs, the exchange format version and helper commands. The exact formats remain open. |
| Possible future extension | [A general pause](#a-general-pause-as-a-future-option) for a wait that needs no operation result. |

## Recommendation

Use the existing try workspace in the Site's `work_dir`. The same exchange
should work on one machine with local storage or across hosts with shared
storage such as NFS. The resolver can submit files even while Hedloom is
offline. Only Exec can commit a result.

**Reuse is the default.** Reuse an eligible result, otherwise check for a
matching pending request before opening a new one. Keep the static Plan and
per-Run history. Add no task store or always-on service.

**One submission per try.** After a validation error, the resolver corrects
the outputs as needed and atomically replaces the response file. Once Exec
commits a verified snapshot, later edits cannot change the accepted result.

**No new declaration parameters.** A delegated operation uses ordinary
inputs, config and outputs. A resolver explicitly supplies the result.
Instructions can be an input file or a config string. The operation's outputs
describe what to submit. A person, agent or service can use the same files.

### Assumptions to check

| Question | Proposed default and limit |
| --- | --- |
| Who can write where? | Assume one resolver at a time per request. It can read the request and inputs and publish a response and outputs. Only Exec writes the journal and accepted evidence. |
| Must all inputs be copied? | Snapshot small files for the first review. Allow stable, verifiable references only when their lifetime is protected. Account for the cost of large copies and keep the original try references. |
| What should continue? | Only consumers of delivered results become eligible. Live waiting can continue automatically. Offline submission has no launch authority. Keep manual launch available through separate submissions. |
| Does a valid answer end work? | A submitted result is data. Stopping a wait and accepting a conclusion are separate actions. |

## What should work first?

An operator reviews one document while an agent reviews another. Each can
work in the try workspace while Python is offline. A live Run can summarize
each completed review immediately. Comparison requires both summaries.

```text
prepare A → review A → summarize A ─┐
                                    ├→ compare
prepare B → review B → summarize B ─┘
```

A **resolver** supplies the declared outputs. While the request is pending,
only work that needs those outputs waits. The request can outlive every Run
waiting for it. No separate pause operation is required for this example.

For a single handoff, first consider ending a Study with exported files and
starting another after review. That works today and keeps the launch decision
with the caller. It leaves the caller to correlate revisions, share pending
reviews and coordinate the join. Those are the reasons to try delegated
operations. A blocking operation that polls a directory would tie up a worker
and complicate recovery. A ticket system would add another source of state.
Keep assignment, notifications, forms and ticket integration outside Hedloom.

## Authoring and inspection

The proposed `delegated(...)` constructor indicates that a resolver supplies
the outputs. Its arguments come from ordinary operations.
Here the Study author also supplies `prepare`, `summarize` and `compare` and
the Site maps the `project` address space.

```python
DOCUMENT = artifact("document")
GUIDE = artifact("guide")

review = delegated(
    name="review",
    inputs={"draft": DOCUMENT, "guide": GUIDE},
    outputs={"report": file("review.txt", kind="report", identity="content")},
)

@study
def pair():
    guide = input_artifact(address("project", "review.md"), artifact=GUIDE)
    a = review.named("review-a")(draft=prepare("A").draft, guide=guide)
    b = review.named("review-b")(draft=prepare("B").draft, guide=guide)
    return {"report": compare(summarize(a.report).out, summarize(b.report).out).report}
```

`review.md` holds the instructions. It could also come from an earlier
operation. For a short literal, replace the guide input with ordinary
`config={"guide": parameter(str)}` and pass the text at the call site.
Neither `guide` nor `instructions` is a reserved name. An operation that
needs no instructions declares none. List the bound inputs and config in
the resolver's README. Do not infer meaning from a filename or port name.

The declared `report` is the answer. There is no separate response schema
for the author to maintain. For a measurement, declare a measurement file
instead. Hedloom checks the declared file binding. A Study that needs to
check units or interpret a verdict can use an ordinary downstream operation.
A file kind alone cannot validate its contents.

Keep the existing defaults of `version="1"` and `execution="reuse"`.
Use `execution="each_submission"` only when a fresh result is required.
Delegation and freshness are independent.

### What changes internally?

[Flow](../flow/src/hedloom_flow/authoring.py) currently binds calls against
a Python signature. Derive a keyword-only signature for a body-free
declaration from its input and config names. Use the declared name where
Flow normally reads the function name. Share ordinary port validation,
keys and output handles. The [façade](../src/hedloom/__init__.py) currently
registers decorated bodies. A delegated operation has no callable to register
or ship. Represent it explicitly in the saved Plan with a reserved delegated
implementation marker. A missing automated body remains an error.

Keep this distinction in the operation definition. A placement policy can
be overridden and is excluded from computation identity. A Study's default
placement should continue to apply to automated work. Show external submission
and ordinary dependencies in the preview. Planning creates no requests.
Reject incompatible placement overrides and unsupported output bindings
before execution. Start with content-identified file outputs.

## Who owns each fact?

| Owner | Implementation boundary |
| --- | --- |
| [Flow](../flow/src/hedloom_flow/authoring.py) | Share operation construction and call validation. Preserve the implementation marker through a Plan round trip. |
| [Exec planning](../exec/src/hedloom_exec/planned.py) and [reuse](../exec/src/hedloom_exec/reuse.py) | Carry the declaration through preparation and finalize identity from bound inputs. Keep one selector for reusable evidence, pending work and new tries. |
| [Exec journal](../exec/src/hedloom_exec/journal.py) and [artifacts](../exec/src/hedloom_exec/artifacts.py) | Own the request, workspace, validation, terminal manifest, selection and retention. Keep Exec independent of Flow, the façade and Dask. |
| [Run controller](../run/src/hedloom_run/controller.py) and [execution handles](../run/src/hedloom_run/execution.py) | Bind consumers, admit work, observe pending requests and deliver outputs through normal readiness rules. |
| [Runtime](../src/hedloom/runtime.py), [history](../src/hedloom/history.py) and [discovery](../src/hedloom/discovery.py) | Expose waits, outcomes and provenance. Offer resolver helpers over the same files. Keep consumer names and Run history out of computation identity. |

### Selection before publication

1. Finalize the normal bundle. Preserve the delegated marker through the
   existing implementation entry point and fingerprint fields so switching
   between automated and delegated work cannot collide. Include ordinary
   version, config, selected input identities and output declarations. Keep
   request IDs, workspace layout, generated README and actual resolver out
   of reusable identity. Declare any validity conditions as ordinary inputs
   or config. Enforce submission permissions separately.
2. A change to the guide's selected identity or literal text changes the
   computation without a manual version bump. For exact review use a
   content-identified draft, and fingerprint the guide itself. Declare any
   referenced files separately. If equal bytes can require a new review,
   include the relevant issuance in config or require freshness.
   [Site source fingerprints](../run/src/hedloom_run/site.py) fall back to
   size and mtime above 64 MiB. For exact review of a direct source, bind a
   full content digest **before selection** or refuse that mode with guidance
   to supply a content-identified file. A digest added after a reuse hit
   cannot correct it. Verify snapshot bytes against the bound digest.
3. With the default `reuse`, check for an eligible successful review first.
   For an exact review, verify the recorded digest of the submitted report
   before delivery and keep the bytes stable during use. Withhold delivery
   on mismatch. If no reusable result is eligible, attach to a matching
   open request or allocate one try under the record claim. Two matching
   consumers can share one request. Preserve the selected try even across
   Studies. Reusing a draft alone never satisfies its review.
4. For `each_submission`, preserve the existing durable observation ID in
   `finalize_invocation`. A new submission gets a new request even for identical
   inputs. An inspector can reopen the exact old request by ID and record its
   response as evidence. A disconnected fresh request must remain discoverable
   by its exact ID for explicit reconciliation or withdrawal, even though no
   later submission will select it. Recovering the original Run after process
   loss would require restoring consumer links and the observation ID. Defer
   that capability. Never substitute an old answer for a fresh obligation.

A later try of the same computation can receive a different report.
Content identity makes that change visible downstream. An identical report
can still permit reuse after a fresh review. Before supporting returned
values, show that a changed answer under the same record also invalidates
its dependents.

## The exchange in one try workspace

**Existing storage.** [Exec's record and try protocol](../docs/internals/attempt-claim-protocol.md#names-and-layout)
gives each computation a record. Its numbered tries share a journal at
`<records_dir>/<record>.jsonl`. Each try has its own workspace at
`<work_dir>/<record>-<try>/`. Follow the recorded workspace after a Site
changes its work root. Report an inaccessible workspace and preserve
ownership markers.

**Proposed behavior.** Bind one request to the try and its exact inputs.
Keep a single editable set of outputs and one published response. When
validation fails, keep the same request open for correction. Exec records
at most one accepted result. The exact journal events and fields remain open.

### Example workspace and files

Only the outer directory below follows the existing try naming convention.
The entries inside illustrate one possible arrangement. The examples use
relative paths so a resolver can mount the workspace at a different location.
Hedloom processes still need access to the paths recorded for their work.

```text
<work_dir>/<record>-<try>/
  README.md                 inputs, config, expected outputs and how to submit
  request.json              immutable request, published last during setup
  inputs/draft.txt          frozen draft
  inputs/review.md          guide supplied by the Study
  response.template.json    prefilled submission receipt
  outputs/review.txt        resolver's working file
  response.json             publish last, replace after failed validation
  review.txt                Exec's immutable copy after acceptance
```

**Example request.** The `record` and `try` values point to the existing
try. The example `schema` number applies only to this exchange file.
The journal has its own layout version. Neither JSON example below defines
the journal format.

```json
{
  "schema": 1,
  "request_id": "review-42",
  "record": "<record>",
  "try": 0,
  "operation": "review",
  "inputs": {
    "draft": {"path": "inputs/draft.txt", "identity": "blake2b-256:<digest>"},
    "guide": {"path": "inputs/review.md", "identity": "<source identity>"}
  },
  "outputs": {"report": {"path": "outputs/review.txt", "kind": "report"}}
}
```

**Example submission.** A person reads the README and guide, writes the
report and publishes the completed receipt. An agent reads the JSON and
follows the same steps. Neither needs Python or Hedloom.
The proposed `response.json` is a generic
submission receipt based on the declared outputs. It binds the files to
this request and signals that writing is finished. No review-specific fields,
decision vocabulary or extra operation arguments are required.

```json
{
  "request_id": "review-42",
  "outputs": {
    "report": {"path": "outputs/review.txt", "bytes": 42, "digest": "<digest>"}
  }
}
```

Finish and close `outputs/review.txt` first. Use the template to describe
the finished bytes. Helpers can fill in lengths and digests, and the README
can show how to obtain them with standard file utilities. Write the receipt
to a temporary file beside `response.json`, then atomically rename it into
place. A draft or an output file alone has no effect.

For example, if the digest is wrong, the resolver fixes the receipt and
publishes it at the same path. If the file itself needs correction, finish
that change first and publish a matching receipt. The request ID and try
stay the same. A correction needs no new folder or CLI call.

Use one resolver at a time for a given request. Independent requests may
proceed in parallel. Revisit separate submission directories only if a Study
needs competing answers or a history of every rejected submission.

### Optional helper examples

These illustrative commands and Python calls use the same submission path.

| Task | Proposed CLI | Proposed Python |
| --- | --- | --- |
| Find waits | `hedloom requests --json` | `requests(site)` |
| Inspect one | `hedloom requests show <id>` | `request(site, id)` |
| Submit | `hedloom resolve <id>` or `hedloom resolve <id> --from answer.json` | `resolve(site, id, answer)` |

For journal-backed inspection use an authorized Site and exact request ID.
List the workspace, revision, status, last validation problem and linked
consumers where known. Derive the list from journals. An incomplete Run
or a directory scan alone cannot establish an open request.
Report “submitted” until the journal confirms resolution.
A Study maker can add an editor or issue tracker using this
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
| Invalid response or mismatched files | Pending with diagnostic | Correct the same submission. Release nothing. |
| Edits after commit | Original result unchanged | Deliver only the accepted snapshot. |
| Valid result satisfying the contract | Succeeded once with manifest | Deliver the declared outputs, then reconsider ready dependents. |
| Consumer stops | Unchanged | Withdraw that consumer. Preserve other consumers and completed evidence. |
| Authorized request withdrawal | Closed without a result | End all waits for this request. Refuse late responses. |
| Infrastructure or delivery failure | Preserve actual try evidence | Use existing error reporting and failure policy. Never manufacture an output. |

### Separate a decision from stopping

A report saying “reject” can satisfy the declared output. The summarizer
should still run. Hedloom never inspects the text to decide which work runs.
If the next step requires approval, a dependency on the report alone would
be unsafe. Finish the Study with the report, let the caller evaluate it for
the exact revision, then submit the follow-up only on approval. If there is
no report to submit, a stop can end a wait without inventing a result. A
generic approval gate remains a separate design question.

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

Keep a consumer-only stop out of the try's terminal evidence. For an
explicit request withdrawal, settle how current cancellation and blocked
outcomes should be reported before introducing another status. Never
promote absent outputs for reuse.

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
- Before adding a scoped stop, account for the generic non-success path
  in `Controller._save`. Carry the cause through `_drive` so descendants
  blocked by a stopped wait cannot trigger failure withdrawal. Test both
  values of `stop_on_failure`. Preserve actual failures and delivery errors.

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

### A general pause as a future option

A Study might hold a branch before an expensive step until an operator
chooses to continue or stop. If the branch needs no new input or output,
a separate pause could express that wait directly.

Leave that choice open. A future design would need to say who can release
the wait, which consumers it affects and what survives a restart. The current
proposal only needs pending delegated requests. It adds no generic pause or
resume API. Resubmission creates a new Run and leaves the old Run's history
intact.

## Storage, publication and recovery

Use the [Site's configured paths](../docs/guide/sites.md). Resolvers only
need the exchange files in `work_dir`. Exec owns the journal in `records_dir`
(which defaults to `work_dir`), and Hedloom maintains history in `runs_dir`.
Verify complete file publication, visibility and permissions wherever the
workspace lives. The [attempt claim protocol](../docs/internals/attempt-claim-protocol.md)
requires exclusive journal access during commit. Sharing the workspace with
a resolver does not require giving that resolver journal access.

### Who can submit?

Permit the resolver to read inputs, write outputs and replace the response.
On a shared account, the example layout assumes cooperative writers. Replacing
a file requires directory permissions that may also allow changes to other
entries. Where isolation is required, confine publication to one writable
area per try and keep the request, inputs, journal and accepted snapshot
outside the resolver's write access. Verify permissions on the actual Site.

Record the observed principal when verifiable, the asserted name separately,
channel, receipt time, revision and response digest. A typed name alone cannot
prove who submitted the result.

### Publish and reconcile

1. **Open.** Reserve the try under the record claim. Persist its unique
   request ID, exact inputs and contract. Stage verified inputs while protected
   from pruning. Flush the files, record durable evidence that the request
   is pending and publish `request.json` last in the example layout.
   Complete interrupted setup under the same ID. Withhold delivery if
   the bound bytes cannot be recovered.
   Drop the record claim before waiting. A conflicting claim calls for a
   later read, never a competing try.
2. **Publish or correct.** Finish the outputs, then publish the complete
   response by same-directory atomic rename, replacing any previous response.
   Never edit the published JSON in place. If publication times out, reread
   the journal and response before retrying. Use the filesystem's supported
   durability operations. Atomic visibility alone cannot ensure durability.
3. **Observe.** Reopen the response on each check. A missing file, delayed
   payload or stale directory listing can be transient. Retry with backoff.
   Recheck the outputs even if the receipt looks unchanged. Never use mtime
   alone to detect a correction or absence to infer withdrawal.
4. **Validate.** Read one complete receipt and copy the declared outputs
   into protected staging. Check request ID, revision, authority, paths,
   types, lengths and digests against the captured bytes. Reject symbolic
   links and traversal. If validation fails, keep the request pending and
   show the latest diagnostic with the observed response digest. Leave the
   resolver's files untouched. A corrected receipt can replace the old one.
5. **Commit.** Under the journal claim, recheck the pending try and request
   and reread the receipt. If it changed during validation, discard the
   staged copy and retry. Serialize withdrawal under the same claim. Commit
   only the verified snapshot, including the receipt and exact file bytes,
   and record their identities in the terminal manifest. Deliver and reuse
   only this snapshot. Never link accepted files to writable originals.

   Once a valid response is published it may be accepted immediately.
   Replacement cannot recall a result already being committed. After an
   interruption, reread the journal. If the try is pending, revalidate the
   current submission. If committed, use its immutable result regardless
   of later edits or deletion of the writable files. Withhold delivery
   while the journal outcome is uncertain.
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

1. **Exercise the exchange in Exec.** Use the review and measurement cases.
   Cover select, open, attach, reconcile, withdraw, prune and replay.
   Test a malformed receipt and a digest mismatch followed by correction
   on the same try. Replace the receipt during validation and check that
   outputs from different submissions never mix. Race two observers with
   withdrawal. Inject crashes before and after commit. After acceptance,
   edit or remove the writable files and verify that delivery and reuse
   still return the original snapshot. Assert at most one terminal result.
2. **Wire a vertical slice.** Test Plan round trips, signature binding and
   preview. Check that a missing body cannot become delegated by accident.
   Verify different identities for otherwise equal automated and delegated
   operations. Extend
   [controller tests](../run/tests/test_async_controller.py) and
   [Runtime tests](../tests/test_async_runtime.py). With one worker and two
   requests pending, run unrelated work. Stop during binding and after entry.
   Attach two Runs, stop one and verify the other receives exactly one result.
   Test clean shutdown, process loss, offline response and resubmission.
3. **Make it usable without a tracker.** Generate the README and template,
   expose request discovery, diagnostics and the optional helpers. Compare
   direct files, CLI and Python for equivalent validation and evidence.
   Verify consumer-specific history and resolver attribution limits. Derive
   the template from declared outputs. Reject missing or extra files and
   stale request IDs. Verify that an arbitrary declared input name works
   and that omitting instructions requires no special case.
   Document the supported slice and update affected unit contracts on adoption.
4. **Test a scoped stop separately.** Exercise both failure policies, joins,
   missing exports and unrelated entered work. Leave generic validators,
   scalar identity modes, request expiry and same-submission recovery for
   concrete use cases.

### Storage scenarios

Run the same exchange tests for each supported configuration. Verify offline
submission, atomic replacement after a validation error, crash recovery
and pruning before and after resolution. Change file contents while preserving
size and mtime, including a source above 64 MiB. Check that exact review
changes identity or refuses before reuse.

- **Local workspace.** Use separate processes on one host. Close Hedloom,
  submit from another process and verify that resubmission reconciles the
  original try. Repeat with a live Runtime.
- **Shared workspace, for example NFS.** Repeat across two hosts on the
  intended filesystem. Check delayed visibility, permissions and recovery
  after an ambiguous publish. Replace the same response across hosts and
  verify that incomplete or mismatched files never release work.
  Where multiple hosts write journals, verify mutual exclusion on the
  journal itself, including after a writer exits. Test any shared admission
  and pruning locks too. The [NFS guidance](../docs/guide/first-farm-run.md)
  identifies cross-host locking as unverified. Record the tested mount
  configuration and limit support claims to the evidence.

### Walkthrough to accept the design

1. Submit the pair with two distinct drafts and one guide. Expect two
   pending requests and zero summaries. Stop the Run and close Python.
   The operator submits A's report offline. No work starts.
2. Submit the same Study again. A reconciles its original try and its
   summary runs once. B keeps its request. The agent submits B's report
   while the Runtime is live. B's summary and comparison each run once.
   Inspect both histories and the exact submitted reports.
3. Resubmit unchanged and expect zero new requests. Edit only B and expect
   one. Change the shared guide and expect two. Repeat with literal instructions
   in config. Confirm that changing only the generated README preserves
   reuse. With `each_submission`, expect two requests per submission.
4. Submit a report recommending rejection. Verify that the summary still
   runs. Separately, stop B's wait before submission. Preserve A's summary
   and explain why B's summary and the comparison are unavailable.
