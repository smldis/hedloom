"""Plan, run and explain an explicitly selected study from the command line."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

from hedloom.discovery import RunHistory
from hedloom.history import validate_name
from hedloom.runtime import run_study
from hedloom.study import Study
from hedloom_run.site import Site


def add_study_commands(commands) -> None:
    plan = commands.add_parser("plan", help="preview an authored study")
    plan.add_argument("source", metavar="PATH.py:FACTORY")
    plan.set_defaults(study_command=_plan)

    run = commands.add_parser("run", help="run an authored study to completion")
    run.add_argument("source", metavar="PATH.py:FACTORY")
    run.add_argument("--site", help="site TOML (defaults to the local site)")
    run.add_argument("--name", help="submission name (defaults to the study name)")
    run.set_defaults(study_command=_run)

    explain = commands.add_parser("explain", help="explain a saved invocation")
    explain.add_argument("run_id", metavar="RUN_ID")
    explain.add_argument("--invocation", required=True, metavar="KEY")
    source = explain.add_mutually_exclusive_group()
    source.add_argument("--site", help="site TOML naming the runs directory")
    source.add_argument("--runs-dir", help="saved runs directory (defaults to .hedloom/runs)")
    explain.set_defaults(study_command=_explain)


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
    with _load_study(arguments.source) as subject:
        print(subject.summary())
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


def _explain(arguments: argparse.Namespace) -> int:
    if arguments.site is not None:
        runs_dir = Site.from_file(arguments.site).runs_dir
    elif arguments.runs_dir is not None:
        runs_dir = arguments.runs_dir
    else:
        runs_dir = Site.local().runs_dir
    item = RunHistory(runs_dir).invocation(arguments.run_id, arguments.invocation)
    print(f"Invocation {item.address!r} in run {arguments.run_id!r}")
    outcome = item.run_reported_outcome
    if item.disposition is not None:
        outcome += f" ({item.disposition})"
    print(f"Run-reported outcome: {outcome}")
    if item.record is not None:
        print(f"Selected attempt: {item.record}#{item.try_number}")
        print(f"Selected execution state: {item.selected_execution_state or 'unreported'}")
        print(f"Journal directory: {item.journal_dir}")
    else:
        print("Selected attempt: none recorded")
    print(f"Workspace: {item.workspace_status}"
          + (f" — {item.workspace}" if item.workspace else ""))
    if item.error:
        print(f"Recorded error: {item.error}")
    if item.block_reason:
        print(f"Recorded block reason: {item.block_reason}")
    for diagnostic in item.diagnostics:
        print(f"Diagnostic: {diagnostic}")
    return 0
