# Retaining failed attempts and reclaiming workspaces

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
rules are selected, any matching rule can select the workspace. Active pins,
the standing reuse selection, successful tries, and unfinished or
unreconciled tries stay protected. A candidate must be inside the configured
work root and carry the ownership marker for the exact try.

Set `keep_latest` once under `[retention]`. Older profiles with a per-rule
setting must remove it from `[[retention.rule]]`. The CLI flag overrides the
policy value for the entire invocation.

```console
hedloom prune --site site.toml --rule "spent failures" --keep-latest 2
hedloom prune --site site.toml --rule "spent failures" --keep-latest 2 --apply
```

A positive window requires complete, settled run history for the same
storage roots. Supply a Site with `runs_dir`, or pass `--runs-dir` along with
`--work-dir` and an optional separate `--records-dir`. Before positive
apply, let active runs settle and stop direct Exec clients and external
workspace readers. Hedloom fences facade admission and history membership
while verifying history, surveying, and applying. Only failed or cancelled
tries covered by verified history can be removed with a positive window.
Every candidate is rechecked under its own record claim.

For automatic cleanup with a zero window, add the following section to the
profile. Hedloom applies the named rules after a successful run. Profiles
cannot combine a positive window with active automatic rules.

```toml
[retention.automatic]
after_run = ["spent failures"]
```

## Pin a failure

Use the run's [exact record and try number](results.md#finding-what-a-run-actually-executed)
to pin the workspace before cleanup.

```console
hedloom pin --site site.toml 'hedloom-0123456789abcdef0123#0' --reason "Investigating failed attempt"
hedloom pins --site site.toml
```

Pruning leaves the `<identity>.jsonl` journal and saved run history in place.
Set a rule's `keep_logs` (default `false`) to `true` to preserve top-level
`stdout.log` and `stderr.log` when present. Pin the try to keep custom diagnostics and other
workspace files.
