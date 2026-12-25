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

## Compare file, historical and current samples

Save this example as a Python file and run it with the Dask extra installed.
It records sample sets A and B. A later study passes three inputs to one flow
and measures their ranges in order. The inputs come from a file, A's saved
export and an operation in the current Plan.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from hedloom import (
    RunHistory, Site, address, artifact, artifacts, file, flow, input_artifact,
    operation, parameter, returned, runtime, study,
)

SAMPLES = artifact("samples")


@operation(
    config={"start": parameter(int), "step": parameter(int)},
    outputs={"samples": file("samples.txt", kind=SAMPLES, identity="content")},
)
def collect(out, *, start, step):
    out.samples.write_text(f"{start}\n{start + step}\n", encoding="utf-8")


@study
def sample_set(start, step):
    return {"raw": collect.named("collect")(start=start, step=step).samples}


@operation(inputs={"samples": artifacts("samples")}, outputs={"spans": returned()})
def measure(samples):
    spans = []
    for path in samples:
        values = [int(line) for line in Path(path).read_text(encoding="utf-8").splitlines()]
        spans.append(max(values) - min(values))
    return {"spans": spans}


@flow
def compare(reference, baseline, current):
    return {"spans": measure.named("measure")([reference, baseline, current]).spans}


@study
def remeasure(baseline):
    reference = input_artifact(address("inputs", "reference.txt"), artifact=SAMPLES)
    current = collect.named("current")(start=30, step=9).samples
    return compare.named("compare")(reference, baseline, current)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        work = Path(directory)
        (work / "reference.txt").write_text("0\n3\n", encoding="utf-8")
        site = Site(
            work_dir=str(work / "work"),
            runs_dir=str(work / "runs"),
            address_spaces={"inputs": str(work)},
        )
        with runtime(site) as live:
            a = live.submit(sample_set(10, 2), name="sample-set").result()
            live.submit(sample_set(20, 7), name="sample-set").result()

        history = RunHistory(site.runs_dir)
        reviewed_baseline = a.run_id
        samples_a = history.artifact(reviewed_baseline, "raw")
        with runtime(site) as live:
            measured = live.submit(remeasure(samples_a), name="remeasure").result()

        print(measured.value)  # [3, 2, 9]
        evidence = history.invocation(measured.run_id, "compare/measure")
        requested = evidence.requested_inputs["samples"][1]
        print(requested["history"]["run_id"], requested["history"]["invocation"])
        print(requested["producer"]["try_number"], requested["producer"]["output"])
```

Pass the historical reference directly to a flow or operation input. Each
member of the collection follows the same artifact contract. The body receives
three file paths in the declared order. The new Plan schedules `current` and
`measure` and reads A from the producing try selected in `sample-set.1`.

## Trace the selection and check availability

In the saved Plan, the source names the `history` resolver and keeps a
`selection` with `history`, `producer` and `artifact_identity` fields. These
record the selected run, full invocation path, producing attempt and captured
identity. The input evidence carries those fields when the source binds. If
the selected run reused earlier work, its history reference identifies the run
you chose and its producer reference identifies the try that wrote the artifact.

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
