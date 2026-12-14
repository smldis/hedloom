# Retaining attempts and reclaiming workspaces

Hedloom surveys try workspaces before removing any files. The policy's
`keep_latest` defaults to zero. A positive value protects the latest distinct
computation revisions for each [stable authored path](authoring.md#stable-paths-for-revision-retention).

A revision is one distinct computation selected for that invocation across
runs. Hedloom orders revisions by the acceptance order of runs that last
selected them. For each of the latest `N` revisions, `keep_latest = N` protects
the exact try from that selection. Failures count, and retries and reuse of
the same computation share one slot.

| What the runs select | What the revision window protects |
| --- | --- |
| `A#0` fails, then a retry of the same computation succeeds as `A#1` | `keep_latest = 1` protects `A#1`. Increasing the count cannot bring `A#0` into that revision slot. |
| `A#0` fails, then edited inputs succeed as `B#0` at the same authored key | `keep_latest = 1` protects `B#0`. A count of two also protects `A#0`. |

A try protected by any lineage stays protected across the Site. Unstable or
ambiguous lineages keep their selected tries. A try without a saved run
selection also stays protected when using a positive window.

## Survey and apply

This profile protects work younger than seven days across all rules. Its
rule selects failed or cancelled tries at least fourteen days old and keeps
their standard logs. The computation journals and try workspaces share
`work`, and the saved runs live in `runs`.

```toml
[study]
work_dir = "work"
runs_dir = "runs"

[retention]
floor = "7d"
keep_latest = 0

[[retention.rule]]
name = "spent failures"
outcome = ["failed", "cancelled"]
older_than = "14d"
keep_logs = true
```

```console
hedloom prune --site site.toml --rule "spent failures"
hedloom prune --site site.toml --rule "spent failures" --apply
```

The survey lists candidates, exclusions, and reclaimable bytes. Use `--json`
for structured results. All conditions in one rule must match. When several
rules are selected, any matching rule can select the workspace. Successful and
currently reusable tries are eligible if a rule matches them. The age floor,
active pins, and revision protection still apply. Unfinished and unreconciled
tries are excluded. Candidates must be inside the configured work root and
carry the ownership marker for the exact try.

Apply takes exclusive, nonblocking locks on the work and records roots.
Facade runs hold shared locks for the duration of their work. When the
roots differ, locking both protects reuse through a shared records root
even across different work roots. Apply refuses while a run holds either
lock. Before applying cleanup, stop direct Exec clients and external
workspace readers that use either root. Hedloom rechecks each candidate under
its record claim and writes `workspace_removal_pending`, which durably
withdraws reuse before deletion. It writes `workspace_removed` after
confirming removal. If deletion is interrupted, rerun the apply to resume
under the same ownership and lock checks. The pending try stays ineligible
for reuse. Run discovery reports `removal-pending` until confirmation and
`reclaimed` afterward. The next execution of an evicted computation allocates
a new try.

Set `keep_latest` once under `[retention]`. Older profiles with a per-rule
setting must remove it from `[[retention.rule]]`. The CLI flag overrides the
policy value for the entire invocation.

```console
hedloom prune --site site.toml --rule "spent failures" --keep-latest 2
hedloom prune --site site.toml --rule "spent failures" --keep-latest 2 --apply
```

A positive window requires complete, settled run history for the same
storage roots. Supply a Site with `runs_dir`, or pass `--runs-dir` along with
`--work-dir` and an optional separate `--records-dir`. For positive apply,
Hedloom also fences facade admission and history membership while verifying
history, surveying, and applying. Only tries covered by verified history can
be removed with a positive window.

For automatic cleanup with a zero window, add the following section to the
profile. Hedloom applies the named rules after a successful run and excludes
the tries selected by that run. Automatic apply also needs the exclusive
locks. Enable it only when direct Exec clients and external
workspace readers can stay clear of eligible workspaces. Profiles cannot
combine a positive window with active automatic rules.

```toml
[retention.automatic]
after_run = ["spent failures"]
```

## Pin a try

Use the run's [exact record and try number](results.md#finding-what-a-run-actually-executed)
to pin the workspace before cleanup.

```console
hedloom pin --site site.toml 'hedloom-0123456789abcdef0123#0' --reason "Investigating failed attempt"
hedloom pins --site site.toml
```

Pruning leaves the `<identity>.jsonl` journal and saved run history in place.
Saved output values and recorded file paths remain inspectable. Files removed
from the workspace become inaccessible at those paths.
`keep_logs` defaults to `false` for each rule, so pruning removes standard
logs along with other workspace files. Set `keep_logs = true` on a rule to
preserve top-level `stdout.log` and `stderr.log` when present. Pin the try
to keep custom diagnostics and other workspace files. If another computation
borrows a path inside a Hedloom-owned workspace, pin the producer before
cleanup. Prune targets owned workspace
files and does not scan other records for references to those paths.
