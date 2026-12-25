# Reuse artifacts from saved runs

Use `RunHistory.artifact` when a new study needs a particular output from a
previous run. Select a run by its full ID and identify either a study export
or an invocation's output port. You can make the selection after the original
Runtime closes and without importing the producer's study module.

```python
from hedloom import RunHistory

history = RunHistory(site.runs_dir)
samples = history.artifact("sample-set.1", "raw")
same_samples = history.artifact("sample-set.1", invocation="collect", output="samples")
```

Both forms identify an exact producing invocation and output port. A label such
as `reviewed_baseline` can be a variable in your application that resolves to a
run ID. The saved dependency keeps the resolved selection even if you later
point the variable at another run.

## Measure earlier samples

Save this example as a Python file and run it with the Dask extra installed.
It records sample sets A and B, then computes the range of A in a separate
study using its saved export. You can apply an updated measurement to earlier
samples this way.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from hedloom import (
    RunHistory, Site, artifact, file, operation, parameter, returned, runtime, study,
)


@operation(
    config={"start": parameter(int), "step": parameter(int)},
    outputs={"samples": file("samples.txt", kind="samples", identity="content")},
)
def collect(out, *, start, step):
    out.samples.write_text(f"{start}\n{start + step}\n", encoding="utf-8")


@study
def sample_set(start, step):
    return {"raw": collect.named("collect")(start=start, step=step).samples}


@operation(inputs={"samples": artifact("samples")}, outputs={"span": returned()})
def measure(samples):
    values = [int(line) for line in Path(samples).read_text(encoding="utf-8").splitlines()]
    return {"span": max(values) - min(values)}


@study
def remeasure(samples):
    return {"span": measure.named("measure")(samples).span}


if __name__ == "__main__":
    with TemporaryDirectory() as work:
        site = Site.local(work)
        with runtime(site) as live:
            a = live.submit(sample_set(10, 2), name="sample-set").result()
            live.submit(sample_set(20, 7), name="sample-set").result()

        history = RunHistory(site.runs_dir)
        reviewed_baseline = a.run_id
        samples_a = history.artifact(reviewed_baseline, "raw")
        with runtime(site) as live:
            measured = live.submit(remeasure(samples_a), name="remeasure").result()

        print(measured.value)  # 2
        evidence = history.invocation(measured.run_id, "measure")
        requested = evidence.requested_inputs["samples"]
        print(requested["history"]["run_id"], requested["history"]["invocation"])
        print(requested["producer"]["try_number"], requested["producer"]["output"])
```

Pass the reference directly to an operation input with a matching artifact
contract. A collection input declared with `artifacts("samples")` accepts a
sequence of references. The operation body receives the usual input value, such
as the sample file's path here. The new Plan contains `measure` and uses the
recorded samples as a source.

## Trace the selection and check availability

The saved Plan records the selected run and its full invocation path. The
input evidence retains that history reference and the producer's store,
record, try number, try start time and output port. The `artifact_identity`
field retains the identity recorded at capture. If the selected run reused
earlier work, its history reference identifies the run you chose and its
producer reference identifies the try that wrote the artifact.

`RunHistory.invocation(...)` shows `requested_inputs` for the selection a run
asked for and `executed_inputs` for the selection the chosen consumer try used.
Two saved runs can point to the same producing try and port. Either selection
can reuse the same consumer computation, and their requested history references
remain distinct. A different producing try is a different historical input,
even with equal bytes.

Keep the source run history and its attempt journal accessible. An unknown
export or port raises `KeyError`. An output without the required evidence
raises `HistoryError` (a `ValueError`). `Study.preview(...)` reports these sources
as unresolved. During submission preparation Hedloom verifies the selection
again and checks the original materialization before running or reusing the
consumer.

| Recorded output | What Hedloom checks |
| --- | --- |
| Returned value or captured stream | The value recorded by the selected try, including `None` for a returned value |
| Content-identified file | A digest of the current file against the captured digest, plus workspace ownership for an owned file |
| Owned file or directory without a content digest | The recorded workspace, shape and captured metadata. Byte-level verification requires a captured content digest. |
| Borrowed path with only a declared identity | Selection raises `HistoryError`. Verifying a borrowed file requires a captured content digest. |

For example, editing a content-identified borrowed file in place causes the new
submission to fail its digest check. If the workspace is reclaimed after
selection, the new submission reports that during preparation. These checks
run even when a previous consumer result is eligible for reuse. Hedloom
requires the original materialization and leaves producer execution to the
caller. Workers need access to the original path for file and directory inputs.

The Runtime uses a shared retention lock on the producer's records store
while the consumer runs. [Pin the producing try](retention.md#pin-a-try) if you
need its owned outputs after the Run settles. The owner of a borrowed file
must keep its bytes stable through execution and can restore the recorded bytes
at the original location. A separate copy can be declared as a new input source,
with its own provenance.
