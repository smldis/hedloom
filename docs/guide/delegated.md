# Delegated operations

Use a delegated operation when a person, agent or service supplies an
operation's outputs. The Study still specifies the inputs, config, outputs and
static dependencies. A pending request lives in the ordinary try workspace
and can be answered while Hedloom is offline.

## Authoring

```python
from hedloom import delegated, file, parameter, returned, study

review = delegated(
    name="review",
    config={"guide": parameter(str)},
    outputs={
        "decision": returned(),
        "report": file("review.txt", kind="report", identity="content"),
    },
)

@study(name="review-study")
def review_study():
    result = review(guide="Write a brief review and return your decision.")
    return {"decision": result.decision, "report": result.report}
```

A delegated declaration has keyword-only input and config arguments and no
Python body. Plan schema 5 records its implementation as
`{"kind": "delegated"}` and its policy as null. Automated declarations identify
their Python implementation explicitly. Declare file inputs with ordinary artifact contracts.
Use `returned()` for JSON values and content-identified `file(...)` outputs
for regular files. Unsupported bindings refuse. Planning creates no request.
Instructions can be supplied as config or as an input file. Their names and
meaning belong to the author.

Ordinary reuse applies by default. A matching successful result is reusable
and matching pending consumers can share one request.
`execution="each_submission"` requests a new result on every submission,
including when the same Study is submitted again after process loss.

Both implementation kinds use the same readiness, binding, consumer lifecycle
and delivery rules. Only dependencies on the pending outputs wait. Independent branches continue
and a pending request occupies no placement worker. A live Run releases its
eligible successors after acceptance. Offline submission starts no new work.
Submit the same Study again with ordinary reuse to continue in a new Run.

A blocking call or normal Runtime context exit can wait indefinitely.
Pass `watch=True` to `run_study` or `runtime` to see live request IDs and paths. To go
offline, use `Runtime.submit`, wait for the desired requests to appear in
the snapshot, then call `run.stop()` and `run.wait()` before closing. Let
independent work finish first if it matters. The stopped Run stays stopped.
A subsequent fresh submission always starts a separate request.

## Finding and answering a request

With a live Run receipt, inspect `run.snapshot().pending_requests`. This
maps invocation addresses to request objects with a `request_id` and
`workspace`. The workspace is a Path. An operator can also inspect requests
from a configured Site, independently of any live Run.

```console
hedloom requests --site site.toml --json
hedloom requests show REQUEST_ID --site site.toml
```

```python
from hedloom import Site, request, requests, resolve

site = Site.from_file("site.toml")
for item in requests(site):
    print(item.request_id, item.status, item.workspace)

item = request(site, request_id)
print(item.record, item.try_number, item.diagnostic, item.consumers)
```

The workspace contains a version 1 `request.json` with the request ID, record,
try, operation name, bound config, input map and output map. Each input names
a symlink relative to the workspace and a digest of its original file.
Each output identifies either a relative file path or a returned JSON value,
along with its declared kind.

A resolver can answer using the files alone.

1. Verify the input digests. Read the symlink targets without modifying them.
2. Write and close all declared file outputs at their supplied paths. These
   must be regular files. Compute their byte counts and digests.
3. Prepare the complete response as UTF-8 JSON. Include the exact
   `request_id` and an `outputs` object with every declared output name.
   Write it to a temporary file beside `response.json`, flush and close it,
   then atomically rename it to `response.json`.

For example, the following response returns a negative decision and a
three-byte report containing `abc` with no newline.

```json
{
  "request_id": "review-17",
  "outputs": {
    "decision": {"approved": false},
    "report": {
      "bytes": 3,
      "digest": "blake2b-256:bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319"
    }
  }
}
```

Digests use BLAKE2b with a 32-byte output, encoded as `blake2b-256:`
followed by 64 lowercase hexadecimal digits. GNU `b2sum -l 256` computes
the hexadecimal part. A returned value can be any valid finite JSON value,
including an explicit `null`. File receipts use exactly the byte count and
digest fields.

Alternatively, save the full response object to a file and submit it
through the CLI or pass it as a Python dictionary to `resolve`.

```console
hedloom resolve REQUEST_ID --site site.toml --from answer.json
```

```python
resolve(site, item.request_id, answer)
```

Without `--from`, `hedloom resolve` reads the response from standard input.
Publication signals submission. Acceptance requires verification of the
request, inputs and all declared outputs. Inspect the request status
(`pending`, `submitted`, `resolved` or `withdrawn`) and diagnostic. Invalid
submissions remain correctable under the same request ID. Fix the response
or output files and publish the corrected response atomically. A valid
submission may be accepted immediately. Once accepted, its returned values
and captured file contents are immutable evidence. Subsequent changes to
resolver files cannot alter the accepted result.

## Stopping and withdrawing

- `run.stop_wait(address, reason="Review deferred")` ends this Run's wait for
  the invocation and blocks its dependent work.
- `run.stop()` stops the entire Run under its existing withdrawal and drain
  rules.
- `withdraw_request(site, request_id, actor="operator", reason="Obsolete draft")`
  (imported from `hedloom`) closes the request for every consumer. A late
  response cannot revive it.

To inspect the scope of withdrawal before closing a request, run
`hedloom requests withdraw REQUEST_ID --site site.toml`. Check the recorded
consumers. Repeat with `--apply --actor NAME --reason TEXT` to close it for
everyone, including consumers that may have attached since inspection.
The actor is an operator-supplied label. Resolver identity remains unknown.

Requests remain open after all consumers leave until accepted or explicitly
withdrawn. A negative decision is still a valid result. Downstream operations
can use that result. If approval must control a subsequent launch, finish the
Study with the decision and let the caller decide whether to submit another
Study.

## Storage and trust

The exchange uses cooperative filesystem access. Keep the original file
targets available and stable until acceptance. Existing retention rules apply.
Give the resolver access to the request, inputs and output directory, and
protect journal and accepted evidence from resolver writes. A request ID or
content digest establishes evidence of the exchange, while attribution requires
independent authentication.

Setup creates private directories and files. For separate accounts the Site
must arrange appropriate permissions and access to the original input paths.
A missing mount or a pruned input can leave a link dangling. Inspect
`request(site, request_id).diagnostic` and restore the exact target before
submitting again. Pin a producer or defer pruning if its evidence must survive.
After acceptance, the selected report remains independent of those links.
Inspect `RunHistory(site.runs_dir).invocation(run_id, address)` for the
request ID, original resolution, executed inputs, missing evidence and any
consumer stop or delivery error.

Shared storage deployments depend on consistent paths, file access, atomic
publication, visibility and journal locking at the actual Site roots.
On each host check visibility after close and rename, link targets, and
permissions. At record and history roots also check hard-link publication.
Multiple writers require working cross-host locks on the journal descriptor,
admission gates and pruning guards. Verify that a second writer sees the
committed prefix after the first exits. If publication times out, reopen
the response and compare its ID and exact bytes. Only retry identical bytes
while the request is still open. Local tests on ext4 verified separate and
combined record and work roots, process exit and journal exclusion. They do
not establish power-loss durability or cross-host NFS behavior. See
[Your first run on a real farm](first-farm-run.md) for the existing boundary
of filesystem evidence.
