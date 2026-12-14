# Preview, run, and explain from the command line

Expose a no-argument factory that returns a `Study`. For example, save this as
`demo.py`:

```python
import sys

from hedloom import operation, run_study, shell, stdout, study


@operation(outputs={"value": stdout()})
def answer():
    return shell(
        sys.executable, "-c", "import sys; print(42); print('Finished', file=sys.stderr)"
    )


@study(name="demo")
def make_study():
    return answer.named("answer")()


if __name__ == "__main__":
    print(run_study(make_study()).value)
```

```console
hedloom plan demo.py:make_study
hedloom run demo.py:make_study
hedloom explain demo.1 --invocation answer
```

Use a path relative to the current directory or an absolute path, followed by
a colon and the factory's name. A no-argument `@study` function works as a factory.
For a study that takes arguments, wrap its call in a no-argument Python function.

Both `plan` and `run` execute the Python file as a module and call its factory.
Use trusted files, and keep direct script execution under the
`if __name__ == "__main__"` guard. The `plan` command prints the study summary
and [reuse evidence](preview.md) without submitting work. Ordinary Python in
the module or factory still runs. Pass `--site site.toml` to inspect the
profile's records and work roots.

`run` waits for completion and prints the run ID, terminal state, and invocation
summary. It exits with status 1 for an unsuccessful run and status 2 for
command errors. The default local Site stores attempt records and workspaces
in `./work` and history in `./runs`. The study's name is used when it is a
valid submission name. Pass `--site` to load a TOML profile or `--name` to
supply a submission name:

```console
hedloom run demo.py:make_study --site site.toml --name baseline
hedloom explain baseline.1 --invocation answer --site site.toml
hedloom explain baseline.1 --invocation answer --runs-dir /shared/studies/runs
```

Supply the complete run ID printed by `run`, including its occurrence number.
`explain` reads `./runs` by default, or accepts either `--site` or
`--runs-dir`. An invocation key can be a complete authored address or a unique
leaf key. The command reports the invocation's saved outcome and disposition,
the exact selected record and try, and any recorded error or block reason. It
also shows the selected execution's observed state and workspace availability.
These observations can change independently of the saved outcome. A run that
never selected an attempt has no attempt reference. Use the reported workspace
or journal file to follow the evidence. See [Run discovery](discovery.md)
for address syntax and additional history queries.

## Inspect saved outputs, logs, and changes

```console
hedloom outputs demo.1
hedloom logs demo.1 --invocation answer
hedloom run demo.py:make_study
hedloom diff demo.1 demo.2
```

These three commands share the history options used by `explain`.
`outputs` lists the named exports in a saved Plan. It prints recorded values,
including `null`, and reports unavailable exports separately. Newly recorded
runs retain their export evidence in history. After work storage is removed,
values remain readable and the command shows files and directories with their
recorded paths and current accessibility.

`logs` reads `stdout.log` and `stderr.log` from the exact selected attempt's
recorded workspace, including logs retained by pruning. Missing or unreadable
streams are reported to stderr. A command that emitted no text may have no log
files. The command exits with status 2 while removal is pending or when it
cannot read either stream.

`diff` matches invocations by their complete authored path. It lists paths
present in only one Plan and shows both saved outcomes, dispositions, and
selected record and try references for matching paths. A different selection
alone may reflect changed inputs, a retry, or another cause. The comparison
reports the observed difference. It exits successfully when both histories can
be compared, including when there are differences.
