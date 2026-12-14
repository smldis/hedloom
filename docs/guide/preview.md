# Preview reuse evidence

Call `Study.preview()` after planning to inspect existing reuse evidence. The
default Site looks under `./work` in the working directory. Pass a Site to
inspect its configured records and work roots.

```python
subject = make_study()
preview = subject.preview(site)
print(preview.summary())

for invocation in preview.invocations:
    print(invocation.address, invocation.status, invocation.reason)
```

Use the same report from the command line. The `--site` option selects a TOML
profile and can be omitted for the default local Site.

```console
hedloom plan demo.py:make_study --site site.toml
```

The command prints the study summary, counts for all three statuses, and the
reason for each invocation.

Each row gives the invocation ID, authored address, operation and placement.
The `reason` field is a machine-readable code and `detail` explains it. When
the computation identity is known, `input_digest` and `record` identify it.
When the journal identifies a candidate, `try_number` identifies that
specific attempt.

| Status | Meaning |
| --- | --- |
| `reusable` | The journal has an eligible candidate for the exact computation, with accessible recorded outputs. |
| `no_evidence` | The exact computation is known and the Site has no record or committed reuse candidate. |
| `unresolved` | The Plan or available evidence leaves identity, placement, eligibility, or access uncertain. |

A plain returned value and a producer-identified artifact can contribute a
downstream identity directly from the Plan. Content-identified and
declared-identity outputs need an observation to resolve downstream identity.
Fresh invocations need a submission identifier. Declared sources need
fingerprints. These inputs leave affected invocations unresolved while
independent branches can still establish their identities.

Preview reads the exact `<identity>.jsonl` journal under the configured
records root, including its candidate manifest, and checks the accessibility
of owned output paths inside the configured attempt workspace. Borrowed outputs, aliased paths and unverified journal
evidence can produce an unresolved row. The inspection uses recorded metadata
and leaves artifact content for execution and result readers.

Treat the report as a snapshot of evidence before submission. A later run
checks identity, readiness, and reuse eligibility again when it reaches each
invocation. A failed result explicitly accepted for reuse still represents a
failed outcome. See [running a study](running.md) and
[results and reuse](results.md).
