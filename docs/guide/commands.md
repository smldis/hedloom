# Preview, run, and explain from the command line

Expose a no-argument factory that returns a `Study`. For example, save this as
`demo.py`:

```python
from hedloom import operation, returned, run_study, study


@operation(outputs={"value": returned()})
def answer():
    return {"value": 42}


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
`if __name__ == "__main__"` guard. `plan` prints the study summary without
submitting work; ordinary Python in the module or factory still runs.

`run` waits for completion and prints the run ID, terminal state, and invocation
summary. It exits with status 1 for an unsuccessful run and status 2 for
command errors. By default it uses the local Site, stores evidence under
`.hedloom` in the working directory, and uses the study's name when it is a
valid submission name. Pass `--site` to load a TOML profile or `--name` to supply
a submission name:

```console
hedloom run demo.py:make_study --site site.toml --name baseline
hedloom explain baseline.1 --invocation answer --site site.toml
hedloom explain baseline.1 --invocation answer --runs-dir /shared/studies/runs
```

Supply the complete run ID printed by `run`, including its occurrence number.
`explain` reads `.hedloom/runs` by default, or accepts either `--site` or
`--runs-dir`. An invocation key can be a complete authored address or a unique
leaf key. The command reports the invocation's saved outcome and disposition,
the exact selected record and try, and any recorded error or block reason. It
also shows the selected execution's observed state and workspace availability.
These observations can change independently of the saved outcome. A run that
never selected an attempt has no attempt reference. Use the reported workspace
or journal directory to follow the evidence. See [Run discovery](discovery.md)
for address syntax and additional history queries.
