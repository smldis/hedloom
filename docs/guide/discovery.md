# Finding runs and live workspaces

`run_study(subject)` defaults to the study's definition name when it is a
valid submission name, with `"study"` as the fallback. Its default local site
stores run history in `./runs`. Inspect those runs with
`hedloom runs list --runs-dir ./runs`.

`Runtime.submit` requires an explicit `name` and a `Site` with a `runs_dir`.
For a Site loaded from TOML, set the work and run roots in `[study]`.
Set `records_dir` as well if records live separately from workspaces.

```toml
[study]
work_dir = "work"
runs_dir = "runs"
```

```python
with runtime(site, watch=True) as live:
    receipt = live.submit(subject, name="investigate-start")
    reference = receipt.accepted()
    run = receipt.wait()
print(run.run_id)       # investigate-start.1, then investigate-start.2
print(run.history)      # persistence status and immutable errors
```

`Study.name` identifies the authored definition. Submission names identify each
request, including reused requests. Each call to `Runtime.submit` provides its
own name. `receipt.accepted()` waits for saved Plan/header publication and
returns its durable reference before preparation finishes. Submission itself
returns an in-memory receipt immediately. Watch mode prints the address after
durable initialization; accepted preparation can still fail without execution.

Names are case-sensitive and match `[A-Za-z0-9][A-Za-z0-9._-]*`. Addresses always
include a positive unpadded occurrence: name `experiment.2` starts at
`experiment.2.1`. There is no latest alias. Permanent atomic reservation
directories prevent number recycling; gaps are valid. `runs_dir` cannot overlap `records_dir` or `work_dir`.

Each published run also has an immutable `acceptance_sequence` in its
`run.json`. The sequence orders accepted runs across submission names under
the same `runs_dir`, independently of host clocks and completion order. A
short filesystem lock covers sequence reservation and header publication.
An interrupted reservation can leave a gap. The acceptance ledger lets
history checks detect a published run whose header is missing or disagrees
with its sequence.

Before a run first binds work, it records its run and work roots in the
computation root's history membership. Execution can share a computation
root across profiles. An operator checking coverage for revision retention
requires a single matching membership and complete history. Preexisting
computation roots with uncertain coverage and computation roots with multiple
memberships refuse that check.

## Inspect from another process

```sh
hedloom runs list --site site.toml
hedloom runs list --site site.toml --name investigate-start --since 2026-09-06 --json
hedloom runs show --site site.toml investigate-start.1
hedloom runs show --site site.toml investigate-start.1 --invocation prepare.1 --json
hedloom runs path --site site.toml investigate-start.1 --invocation prepare.1 --journal
cd "$(hedloom runs path --site site.toml investigate-start.1 --invocation prepare.1 --workspace)"
```

If the submitting script constructed `Site(...)` in Python, supply its
`runs_dir` directly; no TOML profile or original script is needed:

```sh
hedloom runs list --runs-dir /shared/studies/runs
hedloom runs show --runs-dir /shared/studies/runs investigate-start.1 --json
hedloom runs path --runs-dir /shared/studies/runs investigate-start.1 --invocation prepare.1 --workspace
```

`runs list`, `runs show`, and `runs path` require exactly one of `--site` or
`--runs-dir`. Relative run paths resolve against the current directory.
The saved run metadata supplies `records_dir` and `work_dir`.

List results are newest first. `--study` filters the authored definition.
Date-only `--since` means UTC midnight; timestamps require an explicit timezone.
A path command prints one existing absolute path and a newline on success.
`--journal` prints the journal file and `--workspace` prints the selected
try's directory. Both refuse a replacement execution at the same path.
Failure prints only a diagnostic to stderr and exits nonzero.
The journal contains events for all tries. Show identifies the selected try
and reports the file under `journal_path`.

Operations without explicit or sweep keys receive `function_name.N`. Unnamed
flow boundaries use the same rule. Counters belong to each function name in its
containing boundary; explicit and sweep calls do not consume them. Inserting a
call of the same function can renumber later automatic calls. Explicit keys
provide stable meaning across those edits. Keys do not change computation identity.

Invocation addresses join all boundary keys with `/`. A slash inside a key is
spelled `%2F`; other percent escapes refuse. A leaf key works only when unique;
ambiguity reports complete candidate addresses. Old manually constructed Plans
without readable keys refuse submission; existing computation records remain
browseable.

```python
from hedloom import RunHistory
history = RunHistory(site.runs_dir)
runs = history.list_runs(name="investigate-start")
view = history.read_run("investigate-start.1")
invocations = history.list_invocations(view.run_id)
path = history.resolve_path(view.run_id, "prepare.1", workspace=True)
outputs = history.outputs(view.run_id)  # available is separate from value=None
```

Queries need neither the original study module nor a Dask client. They never
launch, poll a scheduler, reconcile, pin, prune, repair, or create directories.
For newly recorded runs, completed history preserves reported outcomes,
executed inputs, and named exports independently of the attempt store. Values
and file metadata can be read after deleting the work directory. File
accessibility and path lookup still depend on the files at the recorded
location. Older runs without saved export evidence report those exports as
unavailable. The history reader does not backfill them from attempt journals.
For incompatible saved-run schemas and directory layouts, see
[storage path migration](storage-migration.md).

To pass a specific export or invocation output to another study, use
[`RunHistory.artifact`](historical-inputs.md).

## Interpreting observations

Run-reported outcome, selected execution state, and history persistence status
are separate fields. A selected execution can succeed after its consumer stops
reporting. Without a final run event, completion is **unreported**: history cannot
tell whether the controller is alive. Last observation time is not a heartbeat.
A torn final append exposes the valid prefix with a diagnostic; malformed complete
events, incompatible schemas and conflicting references refuse.

Selection names the actual try chosen by Exec before blocking launch or
attachment. Workspace binding arrives separately. An interrupted prune
appears as `removal-pending`. Confirmed removal appears as `reclaimed`.
A workspace that disappeared without a removal decision appears as
`missing`.

Initial history publication failure rejects the receipt before acceptance.
Preparation or preparation-evidence failure after acceptance fails the Run
without execution. Later observation failure continues work,
emits a warning and leaves `run.history.status` degraded. Selection errors
travel back with task outcomes. Final evidence can recover a reference with
late provenance, without claiming it was available during execution. After an
append failure the controller stops writing its log and preserves outcomes in
memory. Terminal Run results preserve lifecycle and errors separately from any partial
report. `receipt.wait()` provides unsuccessful results for inspection;
`receipt.result()` raises on unsuccessful completion.

Within one Runtime, compatible ready invocations share execution handles.
Each invocation has a durable binding to its handle before new work is scheduled;
the worker publishes the actual selected try and workspace once beneath that
handle. A later consumer can immediately read an existing selection. Queries
follow these references directly, without scanning for a candidate or waiting for
completion. `execution_id` in an invocation snapshot identifies that dispatch;
it is separate from the computation record and try.

Sharing is decided when an invocation is ready, using its finalized computation
identity and compatible implementation, roots, placement and transport bindings.
Equivalent runtime artifact identities may refer to different suitable paths.
Each consumer records its own candidate inputs; the shared try records the inputs
actually used. Completed history preserves those executed inputs for each
consumer, including runs that reused the try.
A later lookup of a completed execution creates a dispatch and lets Exec decide
reuse or a new try. Independent Runtimes share completed evidence through Exec.
Matching pending delegated requests also remain selectable through Exec.
Joining their active automated executions is unsupported and contention may
still refuse.

If a consumer stops while another needs the execution, its unfinished outcomes
are `cancelled` with disposition `withdrawn`; shared execution can continue.
Its recorded request binding does not claim successful consumption. With no
remaining consumer, a durable gate prevents unstarted work from entering Exec;
already-entered work is awaited and reported truthfully. These decisions do not
cancel the shared Dask future. A dispatch cannot enter Exec twice: automatic
worker replay refuses explicitly rather than redirecting history to a new try.

Exec owns selection accounting and returns it on results and handled failures.
The handle publishes that evidence; Run adds each consumer's identity to its
report. Invocation history records `eligibility`, `disposition`,
`try_outcome` and `run_reported_outcome` independently. The reported outcome
describes the consumer and the try outcome records what it observed of the
selected execution. A successful try can have a failed consumer delivery.
A pending request can outlive a stopped consumer whose try outcome is unset.
`selected_execution_state` may subsequently show newer journal evidence.
All histories and their supporting documents use schema 5. Open earlier
histories with their matching checkout.

The metadata store requires a coherent shared filesystem with atomic mkdir,
rename, hard links, fsync and working advisory locks for the short dispatch gate.
Local in-process workers share the submit-host paths. Pool commands need the
configured shared filesystem on farm nodes; this is not a remote history
service or proof of cross-host filesystem coherence.

## Computations without consumer history

```sh
hedloom attempts list --site site.toml --since 2026-09-06 --outcome failed --json
hedloom attempts show --site site.toml --record RECORD --try 0
```

Every folded try is listed, including old records without run history. Rows carry
operation, times, state, standing status, pins and observed payload availability.
They acquire no invented study owner. Run occurrences start at 1; Exec's existing
try numbers start at 0 and are preserved exactly.

This remains a prototype. Historical local subprocess tests proved live
discovery with a bounded barrier before completion. The async Runtime adds
receipt and acceptance boundaries requiring its own lifecycle checks. Fake-farm evidence tests
placement and concurrency; this feature has not run on a real farm. Comparisons,
GUI, log following, previews, deletion, renaming, migration, retention redesign
and wider inquiry ownership remain outside this release.

## Reproducibility records

Accepted submissions publish compact `reproducibility.json` during preparation,
before execution, including submissions that reuse earlier results. Capture is
enabled by default. During accepted preparation,
`RunHistory.reproducibility(run_id)` can return `{"status": "pending", "reason": ...}`.
If a Run ends before publishing its capture, the result is `status="unavailable"`.
A missing file after the durable `run_prepared` event is corruption and raises
`HistoryError`; it is not silently treated as pending.
Configure capture with `reproducibility=Reproducibility(...)` and read it with
`RunHistory.reproducibility(run_id)`. The module is `hedloom.reproducibility`,
and CLI JSON uses the `reproducibility` field. The initial `Provenance` class and
`provenance=` keyword are removed; current schema-5 history uses the reproducibility
filename only.

The record has two observations, with separate `captured_at` timestamps:

- **Environment:** Python version, installed package names and exact versions,
  direct installation origins, the nearest project `pyproject.toml`, editable
  package manifests, and Git commits, dirty flags and tracked patches. Automatic
  capture does not read lockfiles, collect every ancestor manifest, or retain
  interpreter paths, full platform descriptions or verbose Git status.
- **Submission:** fresh Git references for available entry-script and operation
  source files in clean repositories; saved bytes otherwise. Supplied text/files,
  working directory and arguments are captured for every run.

```python
from hedloom import Reproducibility, RunHistory, runtime

with runtime(site) as live:
    first = live.submit(subject, name="baseline", reproducibility=Reproducibility(
        text="Toolchain release 4",
        files=("setup.sh", "site.toml"),
    )).wait()
    second = live.submit(subject, name="repeat").wait()
    # After changing installed packages or editable dependency sources:
    live.refresh_environment()
    third = live.submit(subject, name="updated").wait()

evidence = RunHistory(site.runs_dir).reproducibility(first.run_id)
print(evidence["environment"]["captured_at"])
print(evidence["captured_at"])
```

The first enabled submission discovers the environment. Later submissions in the
same Runtime reuse it, including concurrent receipt submissions. A lock ensures
that simultaneous first submissions share one discovery. There is no dependency
metadata rescan, dependency manifest reread, or dependency Git command on a cache
hit. Study Git state is observed separately for every submission. The environment
is **assumed unchanged** until explicit refresh: installing a package, editing an
editable dependency, or changing its manifest requires `refresh_environment()`
or a new Runtime. Refresh failures leave the previous snapshot intact; runs
already holding it retain their original observation.

`Reproducibility(project_root=...)` selects a different project. The default is
the submission working directory. Runtimes cache separately for each absolute
project-root spelling, so a Runtime serving several projects cannot confuse
manifests. Refresh a nondefault entry using
`live.refresh_environment(project_root=...)`. No persistent or global automatic
cache is used, and no filesystem change detection is implied.

Standalone submissions can share an explicit immutable snapshot too:

```python
from hedloom import capture_environment, runtime

environment = capture_environment(project_root="/path/to/project")
with runtime(site) as live:
    first = live.submit(subject, name="first", environment=environment)
    second = live.submit(other, name="second", environment=environment)
    first_result, second_result = first.wait(), second.wait()
```

`environment=` works on `Runtime.submit`. It takes precedence over automatic
discovery and the configuration's `project_root`.
`EnvironmentSnapshot.to_data()` returns a copy; editing that copy cannot mutate
future records. Capture a new snapshot to refresh explicitly supplied evidence.
Separate Runtimes otherwise discover their environment independently.

Supplied file paths are relative to the submitting working directory. Files are
copied, never executed; a missing supplied file refuses before operations run.
`Reproducibility(enabled=False)` records an explicit opt-out and performs no
environment discovery. You can explicitly attach a lockfile if a particular run
needs one. Earlier history schemas are unsupported; existing files remain unchanged.

`hedloom runs show --site site.toml baseline.1 --json` includes the saved record.
File bytes are base64-encoded with SHA-256 digests. Dependency manifests appear
under `environment.files`; copied source and supplied files appear under `files`.
Clean study source references appear under `sources`, with repository location,
commit SHA, repository-relative path and blob ID. `study_repositories` records
fresh commit and dirty observations, independently of the cached environment.

For a clean tracked source file, Git stores the bytes already, so the run saves
only its reference. The file's bytes are checked against the committed blob;
staged/unstaged changes, untracked files, an unavailable Git command, or a blob
mismatch fall back to copied bytes. Repository commit/status queries are shared
among sources in the same repository within one capture. Explicit `files=`
attachments always keep their bytes, even if Git could represent them.

Retain the repository and commit. To read a referenced source, run
`git -C <repository> show <commit>:<relative-path>` or check out the commit in a
separate directory. These references do not archive the repository, fetch it,
or automatically restore an environment. Only discovered source files and
explicit attachments are covered; this is not a recursive Python-import or
study-data inventory.
For example, to recover a supplied file after the original has disappeared:

```python
import base64
from pathlib import Path
saved = evidence["files"]["/original/path/setup.sh"]
Path("recovered-setup.sh").write_bytes(base64.b64decode(saved["content"]))
```

To reconstruct an environment, use its recorded Python version and exact package
versions, recover the project manifests and setup files, and restore editable
repositories at their recorded commits with any tracked patches. Retain those
repositories: a commit reference is not a Git archive. Installed versions are a
compact reconstruction aid, not a lockfile with exact distribution artifacts and
hashes. System libraries and remote/external tool environments require supplied
evidence. Arbitrary environment variables and installed package payloads are
not copied.

Dirty dependency patches are retained, but untracked and ignored file contents,
submodule working trees, and external data are not automatically archived.
Available study source files and explicit attachments are exceptions. Gaps are
reported with status `partial`; `captured` means collection completed, not that
an exact rerun is guaranteed. Source bytes are read at submission time, which
cannot reconstruct an already-loaded module whose source was subsequently
edited. Environment Git observations retain their original capture time;
`study_repositories` and `sources` describe the current submission's files.
A dirty study repository marks the record partial: captured source bytes do not
preserve every modified helper, input, or untracked file in that repository.

Caching avoids repeated **discovery**, not repeated storage: each run currently
contains its compact environment snapshot. The record does not change
computation identity or reuse. A reused result may have been produced under a
different environment; its record and try remain the execution reference.
