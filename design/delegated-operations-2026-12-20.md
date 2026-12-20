# Delegated operations and explicit result submission

**Draft for review · 2026-12-20 · [Issue #76](https://github.com/smldis/hedloom/issues/76)**

Baseline [f83272f](https://github.com/smldis/hedloom/tree/f83272f25edd90cd6d3f01c69224a7a38362e5bb).

## Scope of this review

**Settled design choices.** A delegated operation uses ordinary inputs,
config and outputs. Reuse is the default. A person, agent or service
explicitly submits the result through the existing try workspace, even
while Hedloom is offline. The resolver can correct one submission per
try. Once accepted, the result is immutable. Only work waiting for that
result is blocked. No task store, daemon or general pause API is required.

**Study authors choose the result format.** A delegated operation can
return JSON directly through `returned()`, produce files through `file(...)`,
or do both. The author decides what the JSON means and how to validate it.
Hedloom requires no domain schema or special approval fields.

**File inputs use symlinks.** Hedloom creates links under `inputs/`
pointing to the original files. Users keep the targets available through
resolution. Existing pruning rules stay in force. There are no automatic
pins or input copies.

**Implementation target.** Use the [version 1 exchange](#minimum-handoff-contract)
and [operating defaults](#operating-defaults) below for the first implementation.
This is a design proposal. The feature has not shipped.

**Continuity across sessions.** Another permitted person or program should
be able to recover the question, input revisions, instructions if supplied,
submitted result and basis for reuse from the saved Study and its evidence.
A rejected alternative can be worth preserving. The caller decides what
conclusion the evidence supports. Keep this possible without a running
session, a particular interface or a separate task database.

**Existing Hedloom.** [Exec's record and try protocol](../docs/internals/attempt-claim-protocol.md#names-and-layout)
gives each computation a record with numbered tries. They share a journal
at `<records_dir>/<record>.jsonl`. Each try has its own workspace at
`<work_dir>/<record>-<try>/`. Delegation would reuse both.

## Minimum handoff contract

Start with symlinks to regular input files, JSON config and one or more
outputs. Support returned JSON values and regular files with content
identity in the same submission. Decline unsupported bindings
before opening a request. Assume one resolver at a time per request.
Independent requests can proceed in parallel.

### Request and response fields

Use UTF-8 JSON objects. The tables define the exchange fields. Require
those fields and reject unknown protocol fields, duplicate keys, wrong
protocol types and unsupported versions. Use the declared port and config
names as map keys. Use `{}` for an empty input or config map. The request
sets the exchange version for the try, independently of the journal layout.

| `request.json` field | Type and meaning |
| --- | --- |
| `schema` | Integer `1`. |
| `request_id` | Nonempty opaque string issued once by Exec for this request. Persist it across recovery. Never reuse it for another try. |
| `record`, `try` | Existing record name (string) and nonnegative integer try number. |
| `operation` | Declared operation name (string). |
| `config` | Object of bound config values as serialized in the Plan. |
| `inputs` | Object mapping each input to `{path, digest}`. The path names the input symlink. The digest covers the target file's bytes. |
| `outputs` | Map each output name to `{path, kind}` for a file or `{returned: true, kind}` for a JSON value. `kind` is the declared artifact kind (string). |

| `response.json` field | Type and meaning |
| --- | --- |
| `request_id` | Exact string from the pending request. |
| `outputs` | Object with exactly the declared output names. Supply each returned value directly and each file as `{bytes, digest}` with a nonnegative integer byte count. |

Read each entry according to the saved declaration. A `returned()` port
accepts an object, array, string, finite number, Boolean or `null`. A key
with `null` is present. A missing key is an error. The author can choose
any object keys, including `bytes` and `digest`. Hedloom never treats such
a value as a file receipt. Only a file port uses the path from the request.

Exec chooses distinct, slash-separated paths relative to the try workspace.
Reject absolute paths, empty segments, `.` and `..` in protocol paths.
Reserve the exchange paths against collisions with declared final artifacts.

- **Inputs.** Only Exec creates the links under `inputs/`. Each final link
  points to the exact file selected during binding, which may be outside
  the try workspace. Keep its original location and revision in the binding
  evidence. Treat inputs as read-only. Editing a symlink target would
  change the original.
- **File outputs.** The resolver writes regular files under `outputs/`. Reject
  symlinks in output paths, parent directories and the response file.
  A response cannot choose or redirect an input or output location.

A digest is [Exec's file fingerprint](../exec/src/hedloom_exec/artifacts.py),
`blake2b-256:` followed by 64 lowercase hex digits over the exact file bytes.
Use BLAKE2b with a 32-byte output. Helpers can calculate this, as can GNU
`b2sum -l 256` with the prefix added to its hex output.

### Example workspace and files

This example asks the resolver to reproduce the three bytes `abc` with no
newline as its declared output. Only the result is written to `outputs/`.
The original input stays in its producer's workspace.
The identifiers are examples. The same exchange works for the review below.

```text
<work_dir>/<record>-<try>/
  request.json              published by Exec after setup
  inputs/source.txt         symlink to the producer's original file
  outputs/copy.txt          resolver's working file
  response.json             published last by the resolver
```

**Request**

```json
{
  "schema": 1,
  "request_id": "copy-42",
  "record": "hedloom-0123456789abcdef0123",
  "try": 0,
  "operation": "copy",
  "config": {"guide": "Copy the input exactly."},
  "inputs": {
    "source": {
      "path": "inputs/source.txt",
      "digest": "blake2b-256:bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"
    }
  },
  "outputs": {"copy": {"path": "outputs/copy.txt", "kind": "document"}}
}
```

**Response**

```json
{
  "request_id": "copy-42",
  "outputs": {
    "copy": {
      "bytes": 3,
      "digest": "blake2b-256:bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"
    }
  }
}
```

A generated README and prefilled template can help a person use the files.
Neither controls execution. The resolver needs no Hedloom installation,
Python process, journal access or confirmation command.

### Returning a review decision

For a review with `outputs={"decision": returned()}`, the request lists
`"outputs": {"decision": {"returned": true, "kind": "value"}}`. The resolver
can submit just `response.json` without creating a separate output file.

```json
{
  "request_id": "review-17",
  "outputs": {
    "decision": {"approved": false, "reason": "Missing measurements"}
  }
}
```

A Study author who wants a simple yes or no can ask for
`"outputs": {"decision": false}` instead. Neither form needs a `value`
wrapper. A resolver can also supply a file receipt alongside the decision
if the operation declares a report file. The same response submits both.

### File publication and correction

1. **Exec opens the request.** After reuse selection, reserve or recover
   the exact try under its claim. Create directories as needed.
   Create each input symlink and verify the target against the binding.
   Persist the request ID, bound revisions, request digest and pending
   status before exposing the request.
   Publish `request.json` last. Recover interrupted setup with the same ID.
   Never overwrite a different request. Release the claim before waiting.
2. **The resolver submits.** Check the input digests. Write and close all
   requested files at the supplied output paths. Compute lengths and digests.
   Include any returned values directly. Write the complete response to
   a temporary file beside `response.json`. Flush and close it, then
   atomically rename it to `response.json`. Use same-directory atomic
   publication for both JSON files. Only the response signals submission.
   Never edit a published response in place.
3. **The resolver corrects a validation error.** Fix the values or files
   and replace the response the same way, under the same request ID. Keep
   valid published files stable. A valid result may be accepted immediately.
   Replacement cannot recall an earlier valid submission. No additional
   submission directory, identifier or try is needed.

### Validation and acceptance

| Observation | Required behavior |
| --- | --- |
| No response, temporary file or output alone | Remain pending. |
| Malformed response, non-finite number, stale ID, wrong output set, unsafe path, missing file or digest mismatch | Withhold delivery. Report a diagnostic for the observed response. Keep the current request correctable. |
| Input link is missing, retargeted, unreadable or has changed contents | Keep the request pending. Identify the affected input and withhold acceptance until the original binding and bytes can be verified. |
| Request differs from durable evidence | Withhold delivery and report an integrity problem. The resolver cannot redefine the request. |
| Verified response for the current pending try | Commit one protected snapshot under the claim. Only then can eligible consumers receive it. |
| Repeated or changed response after commit | Return the original result. Ignore identical repeats and report conflicts. No second commit or launch follows from the file change. |
| Response to a withdrawn request | Preserve the withdrawal. Reject the late response. |
| A consumer stops | A different consumer can still receive the result. Never reopen the stopped Run. |

A live check or later matching submission can trigger validation. Check
Site authorization, request integrity and the exact try. Before acceptance,
verify each input link against the saved target and recheck the target's
content digest. A missing target or a different revision cannot be fixed by
silently relinking to another try. If the original is restored, revalidate
the response. Revised inputs go through ordinary Study submission.

Read one response. Capture its returned values and copy only the declared
output files into protected staging. Verify each copy's length and digest.
Deliver one independent, immutable result. Never link to the resolver's files.
The output map must match exactly. Unlisted workspace files cannot become
outputs. A failed authority check prevents acceptance. Report it without
exposing protected inputs.

Under the journal claim, recheck that the same try and request are pending
and that the response still matches the observed bytes. If it changed,
discard staging and retry. Serialize withdrawal with acceptance. Persist the
returned values, protected files and response before publishing one terminal
success manifest with the request ID, response digest and captured artifact
identities. Record commit time and the submitting principal if verifiable.
Keep the normal consumer history links. Validation checks JSON syntax,
file integrity and declared bindings. The Study author owns any domain
checks. A structurally valid response can be committed even if the author's
later checks fail.

No claim is held while waiting for the resolver. On restart, the journal
decides recovery. Before commit, revalidate a pending response
and never infer success from staged files. After commit, deliver or reuse
only the accepted snapshot, even if the resolver edits or deletes the
working files. If commit is uncertain, reread the journal before any retry.
Ordinary retention still applies. Report missing accepted artifacts rather
than reconstructing them from the mutable response.

### Storage assumptions and cross-host NFS

The contract applies to local and shared workspaces. A Site must permit
the designated resolver to read the request and inputs and publish files.
Protect the journal and accepted evidence from resolver writes. A shared
account implies cooperative trust. Replacing a file requires directory
permissions that can also permit replacing sibling files. Check actual
permissions. A digest, request ID or typed name cannot establish who acted.

Check capabilities separately at each storage root. Input links are
symlinks. The handoff requires no hard links between workspaces. Existing
[journal creation](../exec/src/hedloom_exec/journal.py),
[execution records](../run/src/hedloom_run/execution.py) and
[Run history](../src/hedloom/history.py) use same-directory hard links for
publication without overwriting an existing file. Check that facility where
those records live, including `work_dir` if it also hosts records. A shared
workspace alone establishes neither publication safety nor locking.

For an NFS deployment, check these conditions on the participating hosts.

- **Input access.** Verify that each link resolves to the intended file on
  both hosts. Sharing the try directory alone may leave a producer path
  or external source inaccessible. Check target permissions and mount paths.
  Report inaccessible inputs without falling back to copies.
- **Workspace.** Both sides must see the same files, support same-directory
  atomic rename and eventually observe closed files on reopen. Individual
  renames cannot publish a set of files atomically. Reopen and revalidate
  when a response appears before its payloads or a directory listing lags.
  Recheck the files even if the response has not changed.
  Do not infer completion or withdrawal from timestamps or watch events.
- **Ambiguous publication.** After a timeout the resolver reopens the response
  and compares its ID and bytes with the intended response. If uncertain,
  retry only identical bytes while the request is known to be open.
  Otherwise seek confirmation from Hedloom.
  File visibility confirms publication at most. Only Exec can confirm commit.
- **Writers.** Check the actual [Site roots](../docs/guide/sites.md).
  `records_dir` defaults to `work_dir`. Resolver access alone needs no second
  journal writer. If several hosts can write journals, verify exclusive
  claims on the journal descriptor and visibility of the committed prefix.
  Host-local locks cannot coordinate writers on different hosts.
  Verify shared admission and pruning locks wherever used. Withhold mutation
  when exclusion cannot be established. The [existing NFS guidance](../docs/guide/first-farm-run.md)
  leaves cross-host exclusion unverified. Local tests cannot establish it.
- **Durability.** Flush writes and use the filesystem's supported file and
  directory synchronization before relying on publication. Atomic rename
  alone gives no guarantee against server power loss or a lost lock lease.

## Operating defaults

1. **Exchange.** Use the fields and digest encoding above. Record and try
   let an operator locate evidence. File sizes help diagnose partial writes.
   The resolver only needs the request ID and declared outputs to respond.
   Direct files are sufficient. Python and CLI helpers are optional clients.
2. **Trust.** Start with cooperative filesystem access. Only a Site-authorized
   operator can withdraw a request through Hedloom. Record attribution when
   verifiable and show it as unknown otherwise. A Site requiring independent
   authentication must supply it outside this exchange.
3. **Lifetime.** A request stays open after its last consumer leaves, with no
   automatic expiry. It ends on acceptance or explicit withdrawal. This makes
   offline work possible and leaves abandoned requests for operators to close.
   List open requests even without consumers. Never infer withdrawal from age.
4. **Continuation.** Release eligible successors automatically in a live Run.
   Offline submission starts no work. Resubmit with ordinary reuse to continue
   in a new Run. Use a Study boundary when a caller must control the next launch.
   A fresh submission always gets its own request.
5. **Evidence.** Extend the existing
   [journal and Run history](#retention-and-compatibility).
   Preserve the original resolution across reuse, including a negative verdict.
   Keep the exchange format independent of internal storage versions.
6. **Storage.** Support local and shared workspaces by verified capability.
   Record the tested roots, locking behavior and durability limits. Cross-host
   NFS support requires the [two-host checks](#storage-scenarios) on the
   actual configuration. No guarantees are inferred from a local test.

Defer simultaneous resolvers for one request, directory results, a general
pause, built-in approval gates, custom validation hooks, expiry, a task
tracker and resuming a fresh submission after process loss. Revisit these
when a concrete workflow needs them.

## Worked Study example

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
the resolver's README when generated. Avoid guessing meaning from names.

The declared `report` is the answer. For a [decision](#returning-a-review-decision)
use `returned()` in place of or alongside the file. The author can describe
the expected shape in the guide and check it in an ordinary downstream
operation or in the caller. For example, check that `approved` is a Boolean
before using it. Hedloom assigns no meaning to the name or contents.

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
before execution. Preserve the distinction between returned values and
content-identified files through planning, delivery and history.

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
   cannot correct it. Verify the linked file against the bound identity.
3. With the default `reuse`, check for an eligible successful review first.
   For an exact review, verify the recorded digest of the submitted report
   before delivery and keep the bytes stable during use. Withhold delivery
   on mismatch. If no reusable result is eligible, attach to a matching
   open request or allocate one try under the record claim. Two matching
   consumers can share one request. Preserve the selected try even across
   Studies. Reusing a draft alone never satisfies its review.
4. For `each_submission`, preserve the existing durable observation ID in
   `finalize_invocation`. A new submission gets a new request even for identical
   inputs. After process loss the original request remains identifiable
   and can be explicitly withdrawn. Resuming the original fresh submission
   is outside version 1. Never attach a new submission to the old request
   or use the old answer to satisfy it.

A later try of the same computation can receive a different answer. Keep
the normal selection rules for the review itself. For downstream reuse,
identify each file by its content and each returned value by its accepted
JSON content. A change from `true` to `false` must invalidate a dependent
summary even under the same producer record. The same value in a new
request can still permit reuse. Exclude request IDs and response formatting.

Today [Exec planning](../exec/src/hedloom_exec/planned.py) can derive ordinary
returned output identities from the producer alone. For delegated values,
defer that identity until a result is available. Preserve JSON types, array
order and explicit `null`. Ignore object key order. Use the same identity
on first delivery, replay and reuse.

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

Exec tracks the request. Each Run tracks its own wait and any work already
admitted. On a failure to deliver a committed result, preserve the try's
actual outcome, report the delivery error and block dependent work.

### Separate a decision from stopping

A returned `false` or a report recommending rejection can be a successful,
reusable result. The summarizer should still run. A dependency on the
decision alone cannot gate work on approval. Finish the Study with the
decision, let the caller validate it for the exact revision and submit the
follow-up only on approval. If there is no result to submit, a stop can
end a wait without inventing one. Version 1 has no approval gate.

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

Record a consumer stop in that Run's history with its scope, reason and
request reference. Leave the shared try unchanged. For explicit request
withdrawal, record a cancelled terminal try with the withdrawal reason.
Keep missing outputs unavailable. Mark affected descendants as blocked by
that cause and let independent branches proceed. Never promote absent
outputs for reuse. Deliver scoped stop support as a separate increment.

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

The proposed live mode makes static successors eligible after delivery.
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

After a crash, leave incomplete history visible. On resubmission with
`reuse`, reconcile a matching pending try before allocating another. A
new Run has new history. A stopped Run stays stopped. After a successful
commit use ordinary selection. Fresh invocations follow the observation
rule above.

### A general pause as a future option

A Study might hold a branch before an expensive step until an operator
chooses to continue or stop. If the branch needs no new input or output,
a separate pause could express that wait directly.

A future design would need to say who can release the wait, which consumers
it affects and what survives a restart. The current proposal only needs
pending delegated requests. It adds no generic pause or
resume API. Resubmission creates a new Run and leaves the old Run's history
intact.

## Retention and compatibility

Use [ordinary pruning and pins](../docs/guide/retention.md) unchanged.
Pruning already skips nonterminal tries. That protects the pending try's
directory, including its symlinks. It gives no protection to a completed
producer's workspace. Existing Run locks can block pruning while the Run is
live. An offline request cannot rely on those locks.

Users manage the lifetime of linked inputs. For example, keep a producer
try with an ordinary pin or defer pruning until resolution. For external
files, keep the original location and bytes stable. Delegation adds no
automatic pins, dependency tracking for pruning or special retention rules.
Digest checks detect mismatches at validation time. They cannot guarantee
that a file remained unchanged throughout an offline review.

After commit, the accepted output is independent of the input symlinks.
Ordinary retention and reuse checks still apply. Preserve resolution
metadata after removal. A recreated directory cannot reopen a try.

Keep the resolver-facing format versioned. Plan readers must refuse unsupported
delegated definitions before dispatch. Extend the existing records as follows.

- **Exec.** Journal the pending request once under the try claim before
  publication. Include its ID, request digest and bound input evidence.
  Reuse the terminal manifest for acceptance or withdrawal. Recovery must
  distinguish a pending request from an abandoned automated execution.
- **Run history.** Persist the pending reference separately from the final
  outcome. Link Run, invocation, execution handle, record, try and request.
  Show the original resolution when another Run reuses it. Keep consumer
  lists out of shared computation identity.
- **Compatibility.** Introduce a new format version for extended records.
  The current [journal](../exec/src/hedloom_exec/journal.py) uses layout 6
  and [history](../src/hedloom/history.py) uses schema 4. Keep those formats
  readable, preserve ordinary records and never append unfamiliar events to
  an old format. Test legacy Plans, journals and histories alongside new
  records. Refuse unsupported versions before mutation.

## Implementation sequence and acceptance checks

Each increment should include its tests. Keep unfinished capabilities out of
public authoring until their execution and recovery paths work together.

1. **Exercise the exchange in Exec.** Start with the three-byte example.
   Verify its fields, digests and accepted copy. Repeat with just a returned
   value and with mixed outputs. Round-trip nested objects, arrays, strings,
   numbers, Booleans and explicit `null` through history and reuse. Distinguish
   a missing key from `null`. Treat a returned object containing `bytes` and
   `digest` as data. Check downstream reuse after reordering object keys and
   invalidation after changing the value under the same record.
   Cover select, open, attach, reconcile, withdraw, prune and replay.
   Accept Exec-created input links. Reject output and response symlinks,
   traversal, unsupported versions, duplicate keys and stale IDs. Test a
   malformed response and a digest mismatch followed by correction
   on the same try. Replace the response during validation and check that
   outputs from different submissions never mix. Race two observers with
   withdrawal. Inject crashes before and after commit. After acceptance,
   edit or remove the writable files and verify that delivery and reuse
   still return the original snapshot. Assert at most one terminal result.
2. **Wire a vertical slice.** Test Plan round trips, signature binding and
   preview. Check that a missing body cannot become delegated by accident.
   Verify different identities for otherwise equal automated and delegated
   operations. Extend the
   [controller tests](../run/tests/test_async_controller.py) and
   [Runtime tests](../tests/test_async_runtime.py). With one worker and two
   requests pending, run unrelated work. Stop during binding and after entry.
   Attach two Runs, stop one and verify the other receives exactly one result.
   Test clean shutdown, process loss, offline response and resubmission.
   Leave a request without consumers, then reconcile it under default reuse.
   With fresh execution, confirm a new request and no delivery of the old
   answer. Verify explicit withdrawal and rejection of a late response.
3. **Make it usable without a tracker.** Generate the README and template,
   expose request discovery, diagnostics and the optional helpers. Compare
   direct files, CLI and Python for equivalent validation and evidence.
   Verify consumer-specific history and resolver attribution limits. Derive
   the template from declared outputs. Reject missing or extra output keys
   and stale request IDs. Verify that an arbitrary input name works
   and that omitting instructions requires no special case.
   Document the supported slice and update affected unit contracts on adoption.
4. **Test a scoped stop separately.** Exercise both failure policies, joins,
   missing exports and unrelated entered work. Check the recorded cause
   and that a consumer stop leaves a shared request open.

### Storage scenarios

Run the same exchange tests for each supported configuration. Verify offline
submission, atomic replacement after a validation error, crash recovery
and ordinary pruning. Verify that setup creates symlinks without duplicating
input data or pinning upstream tries. With no live readers, prune an eligible
producer while a request is pending offline. The link can dangle. Check that
validation reports the input and withholds acceptance. Repeat with a
user-pinned producer and confirm normal resolution. Test changed targets,
including equal-size edits preserving mtime and a source above 64 MiB.
After commit, verify that pruning only the producer leaves the accepted
output intact.

- **Local workspace.** Use separate processes on one host. Close Hedloom,
  submit from another process and verify that resubmission reconciles the
  original try. Repeat with a live Runtime.
- **Shared workspace, for example NFS.** Repeat across two hosts on the
  intended filesystem. Test both a resolvable link and a missing target
  mount on the resolver host. Check delayed visibility and recovery
  after an ambiguous publish. Replace the same response across hosts and
  verify that incomplete or mismatched files never release work.
  Where multiple hosts write journals, verify mutual exclusion on the
  journal itself, including after a writer exits. Confirm that the next
  writer sees the committed prefix. Test any shared admission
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
5. Have a second permitted collaborator start with just the saved Study,
   history and retained evidence. Verify they can identify the exact draft,
   instructions and answer, explain a reuse decision and tell which work
   needs reconsideration after a revision. Repeat after pruning an input
   and check that missing evidence is visible.
