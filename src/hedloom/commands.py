"""Plan, run and inspect a study from the command line."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from shutil import copyfileobj
from stat import S_ISREG
import sys

from hedloom.addresses import display_address
from hedloom.discovery import InvocationSnapshot, RunHistory, RunSnapshot
from hedloom.history import validate_name
from hedloom.runtime import run_study
from hedloom.study import Study
from hedloom_run.site import Site


def add_study_commands(commands) -> None:
    plan = commands.add_parser("plan", help="preview an authored study")
    plan.add_argument("source", metavar="PATH.py:FACTORY")
    plan.add_argument("--site", help="site TOML (defaults to the local site)")
    plan.set_defaults(study_command=_plan)

    run = commands.add_parser("run", help="run an authored study to completion")
    run.add_argument("source", metavar="PATH.py:FACTORY")
    run.add_argument("--site", help="site TOML (defaults to the local site)")
    run.add_argument("--name", help="submission name (defaults to the study name)")
    run.set_defaults(study_command=_run)

    explain = commands.add_parser("explain", help="explain a saved invocation")
    explain.add_argument("run_id", metavar="RUN_ID")
    explain.add_argument("--invocation", required=True, metavar="KEY")
    _history_options(explain)
    explain.set_defaults(study_command=_explain)

    outputs = commands.add_parser("outputs", help="list a run's named exports")
    outputs.add_argument("run_id", metavar="RUN_ID")
    _history_options(outputs)
    outputs.set_defaults(study_command=_outputs)

    logs = commands.add_parser("logs", help="read a selected attempt's logs")
    logs.add_argument("run_id", metavar="RUN_ID")
    logs.add_argument("--invocation", required=True, metavar="KEY")
    _history_options(logs)
    logs.set_defaults(study_command=_logs)

    diff = commands.add_parser("diff", help="compare two runs by authored invocation path")
    diff.add_argument("run_a", metavar="RUN_A")
    diff.add_argument("run_b", metavar="RUN_B")
    _history_options(diff)
    diff.set_defaults(study_command=_diff)


def _history_options(parser: argparse.ArgumentParser) -> None:
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--site", help="site TOML naming the runs directory")
    source.add_argument("--runs-dir", help="saved runs directory (defaults to ./runs)")


def dispatch_study_command(arguments: argparse.Namespace) -> int:
    try:
        return arguments.study_command(arguments)
    except Exception as error:
        print(f"hedloom {arguments.command}: {error}", file=sys.stderr)
        return 2


@contextmanager
def _load_study(source: str) -> Iterator[Study]:
    filename, separator, factory_name = source.rpartition(":")
    if not separator or not filename or not factory_name.isidentifier():
        raise ValueError("specify a Python file and no-argument factory as PATH.py:FACTORY")
    path = Path(filename).resolve()
    if path.suffix != ".py" or not path.is_file():
        raise ValueError(f"study source must be an existing .py file: {path}")

    # Keep the name stable across calls so the operation identity can be reused.
    module_name = f"_hedloom_study_{path.stem}"
    spec = spec_from_file_location(module_name, path)
    module = module_from_spec(spec)
    original_module = sys.modules.get(module_name)
    original_path = sys.path
    sys.modules[module_name] = module
    sys.path = [str(path.parent), *original_path]
    try:
        try:
            # Compile fresh source. Planning need not create bytecode on disk,
            # and both commands should see edits immediately.
            exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
            factory = getattr(module, factory_name, None)
            if not callable(factory):
                raise TypeError(f"{factory_name!r} must name a callable factory")
            subject = factory()
            if not isinstance(subject, Study):
                raise TypeError(f"{factory_name!r} must return a Study")
        except (Exception, SystemExit) as error:
            raise ValueError(f"{source}: {type(error).__name__}: {error}") from error
        yield subject
    finally:
        sys.path = original_path
        if original_module is None:
            sys.modules.pop(module_name, None)
        else:
            sys.modules[module_name] = original_module


def _plan(arguments: argparse.Namespace) -> int:
    site = Site.from_file(arguments.site) if arguments.site is not None else None
    with _load_study(arguments.source) as subject:
        preview = subject.preview(site)
        print(subject.summary())
        print()
        print(preview.summary())
    return 0


def _run(arguments: argparse.Namespace) -> int:
    if arguments.name is not None:
        validate_name(arguments.name)
    site = Site.from_file(arguments.site) if arguments.site is not None else None
    with _load_study(arguments.source) as subject:
        result = run_study(subject, site=site, name=arguments.name)
    print("  ".join(filter(None, (result.run_id, result.state.lower()))))
    summary = result.summary()
    if summary:
        print(summary)
    if result.error:
        print(f"hedloom run: {result.error}", file=sys.stderr)
    return 0 if result.succeeded else 1


def _history(arguments: argparse.Namespace) -> RunHistory:
    if arguments.site is not None:
        runs_dir = Site.from_file(arguments.site).runs_dir
    elif arguments.runs_dir is not None:
        runs_dir = arguments.runs_dir
    else:
        runs_dir = Site.local().runs_dir
    return RunHistory(runs_dir)


def _reported_outcome(item: InvocationSnapshot) -> str:
    outcome = item.run_reported_outcome
    if item.disposition is not None:
        outcome += f" ({item.disposition})"
    return outcome


def _selection_label(item: InvocationSnapshot) -> str:
    if item.record is None:
        return "none recorded"
    return f"{item.record}#{item.try_number}"


def _explain(arguments: argparse.Namespace) -> int:
    item = _history(arguments).invocation(arguments.run_id, arguments.invocation)
    print(f"Invocation {item.address!r} in run {arguments.run_id!r}")
    print(f"Run-reported outcome: {_reported_outcome(item)}")
    print(f"Selected attempt: {_selection_label(item)}")
    if item.record is not None:
        print(f"Selected execution state: {item.selected_execution_state or 'unreported'}")
        print(f"Journal: {item.journal_path}")
    print(f"Workspace: {item.workspace_status}"
          + (f" — {item.workspace}" if item.workspace else ""))
    if item.error:
        print(f"Recorded error: {item.error}")
    if item.block_reason:
        print(f"Recorded block reason: {item.block_reason}")
    for diagnostic in item.diagnostics:
        print(f"Diagnostic: {diagnostic}")
    return 0


def _outputs(arguments: argparse.Namespace) -> int:
    outputs = _history(arguments).outputs(arguments.run_id)
    if not outputs:
        print("No named exports.")
    for name, output in outputs.items():
        artifact = output["artifact"]
        if not output["available"]:
            print(f"{name!r}  unavailable")
        elif artifact is not None and artifact.get("address") is not None:
            access = "accessible" if output["accessible"] else "inaccessible"
            ownership = artifact.get("ownership")
            kind = f"{ownership} {artifact['kind']}" if ownership else artifact["kind"]
            print(f"{name!r}  {kind}  {access}  {artifact['address']}")
        else:
            print(f"{name!r}  {json.dumps(output['value'], sort_keys=True)}")
    return 0


def _logs(arguments: argparse.Namespace) -> int:
    item = _history(arguments).invocation(arguments.run_id, arguments.invocation)
    if item.record is None:
        raise ValueError(f"{item.address!r} has no recorded attempt selection")
    if item.workspace is None or item.workspace_status not in {"available", "reclaimed"}:
        location = f" — {item.workspace}" if item.workspace else ""
        raise ValueError(f"workspace for {item.address!r} is {item.workspace_status}{location}")
    if not item.journal_verified:
        raise ValueError("the selected journal is unavailable or unverified")

    workspace = Path(item.workspace)
    found = False
    for name in ("stdout.log", "stderr.log"):
        path = workspace / name
        try:
            if not S_ISREG(path.lstat().st_mode):
                raise ValueError("expected a regular log file")
            with path.open(encoding="utf-8", errors="replace") as stream:
                print(f"==> {path} <==")
                copyfileobj(stream, sys.stdout)
                print()
            found = True
        except FileNotFoundError:
            print(f"hedloom logs: missing {path}", file=sys.stderr)
        except (OSError, ValueError) as error:
            print(f"hedloom logs: cannot read {path}: {error}", file=sys.stderr)
    return 0 if found else 2


def _by_path(run: RunSnapshot) -> dict[tuple[str, ...], InvocationSnapshot]:
    by_path = {item.components: item for item in run.invocations}
    if len(by_path) != len(run.invocations):
        raise ValueError(f"run {run.run_id!r} has ambiguous authored invocation paths")
    return by_path


def _diff(arguments: argparse.Namespace) -> int:
    history = _history(arguments)
    first, second = history.read_run(arguments.run_a), history.read_run(arguments.run_b)
    left, right = _by_path(first), _by_path(second)
    for run in (first, second):
        print(f"{run.run_id}  study {run.study_name!r}  "
              f"{run.run_reported_outcome}  history {run.history_status}")
    paths = left.keys() | right.keys()
    if not paths:
        print("No invocations in either Plan.")
    for path in sorted(paths):
        print(display_address(path))
        a, b = left.get(path), right.get(path)
        for run, item in ((first, a), (second, b)):
            if item is None:
                print(f"  {run.run_id}  absent from Plan")
            else:
                print(f"  {run.run_id}  {_reported_outcome(item)}  selection {_selection_label(item)}")
        if a is None or b is None or a.record is None or b.record is None:
            continue
        if a.record == b.record and a.journal_path != b.journal_path:
            print(f"  Recorded journal locations differ: {a.journal_path} and {b.journal_path}")
        elif (a.record, a.try_number) == (b.record, b.try_number):
            print("  Same selected attempt")
        else:
            print("  Different selected attempts. Cause undetermined.")
    return 0
