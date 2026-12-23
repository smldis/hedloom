---
name: hedloom-study
description: Author or modify Hedloom studies, preview reuse, submit runs, read results, and compare saved runs. Use for study operation, not engine development.
---

Use the public `hedloom` facade in the project's Python environment. Locate the study and its Site or history directory. For saved evidence, go straight to **Discover saved runs** without importing the study. For planning only, stop before submission.

## Author and inspect

Calling a `@study` builds a static Plan. A `@flow` composes calls and returns handles or mappings. Wire output ports into inputs or exports. Never read results or branch on them while planning. If later work depends on a result, let the caller build a separate Plan after observing it. Operation bodies cannot schedule work.

```python
from hedloom import Site, operation, parameter, returned, study

@operation(config={"n": parameter(int)}, outputs={"square": returned(kind="number")})
def compute(*, n):
    return {"square": n * n}

@study(name="squares")
def make_study(n=3):
    return {"answer": compute.named("compute")(n=n).square}
```

- Put parameters in `config` and dependencies in `inputs`. Match kinds with `artifact("number")` for one input or `artifacts("number")` for a collection. Declare external sources with `input_artifact`. Hidden dependencies can invalidate reuse assumptions.
- For `returned(...)` ports, return a mapping keyed by declared output names. For `outputs={"report": file("report.json")}`, accept `out` and write `out.report`. Return `shell(...)` for a command to run at its placement.
- Keep stable keys with `.named(...)` or `sweep(points, key="key")`. When changing parameters, preserve unrelated bodies. Declared config, input identities and operation source affect reuse. Renaming a key, study or submission does not force fresh work.

Use `subject = make_study()` and `print(subject.summary())` to inspect the Plan. For provisional reuse evidence, inspect `subject.preview(site).invocations` by address, status and reason. Distinguish `unresolved` (uncertain) from `no_evidence` (known identity without a candidate) and `reusable` (eligible candidate).

For a trusted no-argument factory, `hedloom plan demo.py:make_study --site site.toml` previews without submission. Both `plan` and `run` execute module and factory code. Guard script entry points with `if __name__ == "__main__":`. Preview through the same entry point as execution because inferred operation names include the module.

## Submit authorized work

Preserve requested placement and concurrency. Use `locally=True` only for an authorized local override. Execution needs the Dask extra.

`Site.local()` uses `./work` for records and workspaces and `./runs` for history. `Site.from_file("site.toml")` resolves paths relative to the profile.

```toml
[study]
work_dir = "work"
runs_dir = "runs"
```

`records_dir` defaults to `work_dir`. Set it only to store records separately from workspaces. Keep `runs_dir` disjoint from both.

For one completed `RunResult`, use `run_study`. Omitting `site` selects `Site.local()`. The submission name defaults to the study name if valid, otherwise `"study"`. Pass `require_success=True` to raise on unsuccessful completion.

```python
from hedloom import run_study

site = Site.from_file("site.toml")
result = run_study(subject, site=site, name="request")
```

For progress, overlapping submissions or shared pools, retain one Runtime. To overlap independent Runs within its placement budget, submit them before waiting.

```python
from hedloom import runtime

with runtime(site) as live:
    receipt = live.submit(subject, name="request")
    result = receipt.wait()
```

`submit` returns a Run receipt immediately. `receipt.accepted()` waits for durable acceptance, `snapshot()` and `done()` inspect progress, `wait()` returns any terminal result and `result()` requires success. A wait timeout leaves the Run active. Normal context exit drains work.

For `delegated(...)` operations, an external provider supplies outputs. Blocking calls and context exit can wait indefinitely. Inspect `receipt.snapshot().pending_requests` and consult `docs/guide/delegated.md` before going offline or answering a request.

## Read results

Check `result.succeeded` separately from `result.history.status` and retain the actual `result.run_id` if assigned. Execution can succeed with a failing verdict.

- `result.value` requires exactly one accessible export. Zero or multiple exports raise `ValueError`. An unavailable sole export raises `OutputUnavailable`.
- For `output = result.outputs["answer"]`, distinguish `.available` (produced) from `.accessible` (accessible now). A returned `.value` can be `None`. For files and directories, `.value` is the recorded address and `.path` checks current access.
- Inspect `output.outcome`, `result.report.outcomes` or `result.explain(key)` for execution evidence. `result[key].reused` checks one invocation. `result.reused` and `result.failures` select matching outcomes.

## Discover saved runs

```python
from hedloom import RunHistory, Site

history = RunHistory(Site.from_file("site.toml").runs_dir)
for view in history.list_runs(name="request"):  # newest first, optional study= filter
    print(view.run_id, view.run_reported_outcome, view.history_status)
    for item in view.invocations:
        print(item.address, item.disposition, item.record, item.try_number)
```

Use a discovered ID with `history.read_run(run_id)` or `history.outputs(run_id)`. There is no latest alias. Saved exports are dictionaries with `available`, `accessible`, `value` and `artifact` keys. Distinguish `item.run_reported_outcome` from `item.selected_execution_state`. An unreported completion or missing file alone does not establish failure.

Compare full addresses across runs. Within the same store, matching non-null record and try pairs identify shared evidence. Check saved `item.disposition == "reused"` for actual reuse, since overlapping Runs can share live work. Use `history.resolve_path(run_id, address, workspace=True)` for an existing workspace. Nested addresses use `/` and ambiguous leaves require the full address.

CLI examples use a direct history directory. Substitute `--site site.toml` for `--runs-dir ./runs` when using a profile. Replace placeholders with discovered IDs and addresses.

```console
hedloom runs list --runs-dir ./runs --name request --json
hedloom runs show RUN_ID --runs-dir ./runs --json
hedloom runs path RUN_ID --invocation ADDRESS --workspace --runs-dir ./runs
hedloom outputs RUN_ID --runs-dir ./runs
hedloom explain RUN_ID --invocation ADDRESS --runs-dir ./runs
hedloom diff FIRST_ID SECOND_ID --runs-dir ./runs
```

For details, use the matching checkout's `docs/guide/` pages on authoring, preview, running, results, sites, runtime-artifacts (fresh acquisition and identity), commands or discovery. Dated `design/` proposals do not establish current behavior.
