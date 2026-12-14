#!/usr/bin/env python3
"""Measure retry depth and storage in one records directory.

Usage:
    PYTHONPATH=exec/src python tools/attempt-census.py RECORDS_DIR [WORK_DIR]

By default the work directory is also the journal directory. The reader
creates nothing and reports journal files and try workspaces separately.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import os
from pathlib import Path
import stat
import sys
import time

from hedloom_exec.identity import IdentityError, parse_try_name
from hedloom_exec.journal import AttemptJournal
from hedloom_exec.watch import ObservationLog


def _disk_usage(path: Path) -> tuple[int, int]:
    """Return allocated file bytes and entry count for a file or directory."""

    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return 0, 0
    if not stat.S_ISDIR(metadata.st_mode):
        return metadata.st_blocks * 512, 1
    total = 0
    entries = 0
    for directory, _directories, filenames in os.walk(path):
        entries += 1
        for name in filenames:
            try:
                metadata = os.lstat(os.path.join(directory, name))
            except OSError:
                continue
            total += metadata.st_blocks * 512
            entries += 1
    return total, entries


def _workspace_usage(root: Path) -> tuple[int, int]:
    total = entries = 0
    if root.is_dir():
        for path in root.iterdir():
            try:
                parse_try_name(path.name)
            except IdentityError:
                continue
            if path.is_dir() and not path.is_symlink():
                allocated, count = _disk_usage(path)
                total += allocated
                entries += count
    return total, entries


def _percentile(values: list[int], fraction: float) -> int:
    if not values:
        return 0
    return values[min(len(values) - 1, int(len(values) * fraction))]


def census(records_dir: Path, work_dir: Path | None = None) -> str:
    """Return a reproducible, human-readable census without changing storage."""

    workspaces = work_dir or records_dir

    started = time.perf_counter()
    journals = tuple(AttemptJournal.discover(records_dir)) if records_dir.is_dir() else ()
    directory_seconds = time.perf_counter() - started

    numbers: dict[str, list[int]] = defaultdict(list)
    outcomes: Counter[str] = Counter()
    started = time.perf_counter()
    for journal in journals:
        state = journal.fold()
        for item in state.tries:
            outcome = item.outcome or item.phase
            outcomes[outcome] += 1
            numbers[journal.identity].append(item.number)
    scan_seconds = time.perf_counter() - started

    depths = sorted(len(group) for group in numbers.values())
    deepest = max((max(group) for group in numbers.values()), default=-1)
    record_bytes = record_entries = 0
    for journal in journals:
        for path in (journal.log_path, ObservationLog(records_dir, journal.identity).path):
            allocated, count = _disk_usage(path)
            record_bytes += allocated
            record_entries += count
    workspace_bytes, workspace_entries = _workspace_usage(workspaces)

    lines = [
        f"records_dir          {records_dir}",
        f"work_dir             {workspaces}",
        f"record journals      {len(journals)}",
        f"try outcomes         {dict(outcomes)}",
        "",
        f"records                      {len(numbers)}",
        "  tries per record     "
        f"max {max(depths, default=0)}  p95 {_percentile(depths, 0.95)}  "
        f"median {_percentile(depths, 0.5)}",
        f"  deepest try in use         {deepest}",
        f"  records with >=5 tries     {sum(depth >= 5 for depth in depths)}",
        "",
        f"records   {record_bytes / 1048576:9.1f} MiB   {record_entries:>7} entries",
        f"workspaces{workspace_bytes / 1048576:9.1f} MiB   {workspace_entries:>7} entries",
    ]
    if record_bytes:
        lines.append(
            f"  workspace:record byte ratio  {workspace_bytes / record_bytes:.1f}x"
        )
    lines.extend(
        [
            "",
            f"readdir+sort {directory_seconds * 1000:.1f} ms   "
            f"read+fold+derive {scan_seconds * 1000:.1f} ms   "
            f"({scan_seconds / max(len(journals), 1) * 1e6:.0f} us/record)",
        ]
    )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("records_dir", type=Path)
    parser.add_argument("work_dir", nargs="?", type=Path)
    arguments = parser.parse_args(sys.argv[1:] if argv is None else argv)
    records_dir = arguments.records_dir.resolve()
    workspace = (
        arguments.work_dir.resolve() if arguments.work_dir else None
    )
    print(census(records_dir, workspace))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
