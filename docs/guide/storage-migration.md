# Storage paths and migration

Hedloom names three locations. By default, the local Site uses `./work` for
records and try workspaces and `./runs` for history. Explicit paths can live on
different filesystems.

| Purpose | Python `Site(...)` and `[study]` TOML | CLI path flag |
| --- | --- | --- |
| Shared computation records | `records_dir` (defaults to `work_dir`) | `--records-dir` when separate from `--work-dir` |
| Saved named submissions | `runs_dir` | `--runs-dir` for `runs` discovery |
| Per-try files | `work_dir` | `--work-dir` for pin, unpin, pins, and prune |

Edit scripts and profiles manually: `Site.root` / `[study] root` becomes
`records_dir`; `record_root` in lower-level calls and saved producer references
becomes `records_dir`; `Site.history_root` / `[study] history_root` becomes
`runs_dir`; `Site.workspace_root` / `[study] workspace_root` becomes `work_dir`.
The lower-level `hedloom_exec.execute`, `AttemptJournal`, `scan_attempts`,
`prune.survey`, `pins.resolve_selector`, `watch.status_of`,
`watch.live_attempts`, `watch.observe`, `hedloom.discovery.list_attempts`,
and the async Controller record-location configuration now
use `records_dir`. `Survey.records_dir` and its `as_data()["records_dir"]`
replace the old `root` field and key. APIs that accept a try-location argument
use `work_dir`, including `workspace_path` and `workspace_for` when called by
keyword. The `RunHistory` constructor takes
`runs_dir`. CLI `--root`, `--history-root`, and `--workspace-root` become
`--records-dir`, `--runs-dir`, and `--work-dir`, respectively. There are no
old-name aliases. Stale TOML fields and CLI flags refuse with a replacement
message; old Python keywords fail at the call site.

For `pin`, `unpin`, `pins`, and `prune`, pass `--work-dir` alone when
records and workspaces share a directory. Add `--records-dir` if they live
separately. For `runs path`, replace `--journal-dir` with `--journal` to get
the journal file. The invocation view reports it as `journal_path`.

The current layout is:

```text
records_dir/<identity>.jsonl               journal with reuse decisions, manifests, pins
records_dir/<identity>.observations.jsonl  optional scheduler observations
work_dir/<identity>-<try>/                 files from one try
runs_dir/<submission>.<occurrence>/        plan.json, run.json, events, selections
runs_dir/_meta/allocations/                occurrence reservations
runs_dir/_meta/executions/                 shared dispatch handles
```

Automated Studies use history schema 4. A Study with delegated operations
uses schema 5 for its Run header and events, including the selected request
reference. Unchanged supporting documents retain their existing formats.
`run.json` records `records_dir` and `work_dir` in place of `record_root` and
`workspace_root`. Produced artifact references likewise use `records_dir`.
Run readers require the direct run directory and schema 4 or 5. They refuse a
previous `runs_dir/runs/` or `runs_dir/allocations/` tree. They do not promise
to read schema-3 or earlier saved runs, reinterpret old metadata, or relocate
saved data.
Keep old evidence intact if it matters. To use a fresh location, choose a new
`runs_dir` and make new submissions; manually inspect old saved runs with a
matching older checkout when needed. No automatic migration is performed.

Exec attempt-record readers accept layouts 6 and 7. The header on the first line of
`<identity>.jsonl` declares the format, layout version, and record identity.
A terminal event commits the try's manifest, outcome, and automatic success
promotion. The claim is on the journal file. Inspect older records with their
matching checkout. Use fresh storage for new submissions.

A saved try's original work directory comes from its receipt even when a
later Site names another `work_dir`. The low-level Exec and
Run calls retain their optional `work_dir` fallback: when omitted, a try that
needs files uses the records location. Facade submissions still require
`runs_dir`; they do not silently stop saving consumer history.
