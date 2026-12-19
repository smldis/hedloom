"""Jobqueue worker allocations with an attached, immediately owned LSF client."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack, suppress
import errno
import logging
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import uuid
import weakref

from dask_jobqueue.lsf import LSFJob
from distributed.deploy.spec import ProcessInterface
from distributed.diagnostics.plugin import SchedulerPlugin

from hedloom_exec.transport import TransportError

logger = logging.getLogger(__name__)
_HELPER = Path(__file__).with_name("_lsf_owner.py")
_HEADER_OPTIONS = {"-J", "-q", "-P", "-n", "-M", "-W", "-R"}
_ACCEPTED = re.compile(rb"Job <(\d+)> is submitted\b")
_DIAGNOSTIC_LIMIT = 4096
_START_TIMEOUT = 5
_STOP_TIMEOUT = 3


def interactive_bsub():
    if sys.platform != "linux":
        raise TransportError("interactive LSF pools require Linux parent-death binding")
    executable = shutil.which("bsub")
    if executable is None:
        raise TransportError("interactive LSF pool requires bsub on PATH")
    executable = os.path.abspath(executable)
    # Credential-changing exec can clear PR_SET_PDEATHSIG.
    if os.stat(executable).st_mode & (stat.S_ISUID | stat.S_ISGID):
        raise TransportError("interactive LSF pool requires bsub without setuid or setgid")
    try:
        capabilities = os.getxattr(executable, "security.capability")
    except OSError as error:
        if error.errno not in (errno.ENODATA, errno.ENOTSUP):
            raise TransportError("could not check bsub file capabilities") from error
    else:
        if capabilities:
            raise TransportError("interactive LSF pool requires bsub without file capabilities")
    return executable


class Launches(SchedulerPlugin):
    """Local launcher state, exposed to clients through the owned scheduler."""

    def __init__(self):
        self.cluster = None
        self.failed = {}
        self.startup_errors = {}
        self.registered = set()

    async def start(self, scheduler):
        scheduler.hedloom_interactive_launches = self

    def add_worker(self, scheduler, worker, **kwargs):
        self.registered.add(scheduler.workers[worker].name)

    def bind(self, cluster):
        self.cluster = weakref.ref(cluster)

    def failure(self):
        cluster = self.cluster() if self.cluster is not None else None
        if cluster is None:
            return "interactive LSF pool is unavailable"
        desired = cluster.worker_spec.keys()
        if not desired:
            return "interactive LSF pool has no configured workers"
        if desired <= self.failed.keys():
            return f"interactive LSF pool lost all allocations: {self.failed[next(iter(desired))]}"
        return None


async def _reader(stack, fd):
    pipe = stack.enter_context(os.fdopen(fd, "rb", buffering=0))
    reader = asyncio.StreamReader(limit=_DIAGNOSTIC_LIMIT)
    transport, _ = await asyncio.get_running_loop().connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), pipe,
    )
    stack.callback(transport.close)
    return reader


class InteractiveLSFJob(LSFJob):
    """Keep Jobqueue's resource conversion and worker script, replace submission."""

    def __init__(self, scheduler=None, *, launches, bsub, script_directory, **kwargs):
        super().__init__(scheduler=scheduler, **kwargs)
        self._launches = launches
        self._bsub = bsub
        self._script_directory = script_directory
        if self.job_extra_directives or self.job_directives_skip:
            raise TransportError("interactive LSF pools do not support Jobqueue directive overrides")
        self._arguments = []
        for line in self.job_header.splitlines():
            parts = shlex.split(line)
            if len(parts) != 3 or parts[0] != "#BSUB" or parts[1] not in _HEADER_OPTIONS:
                raise TransportError("interactive LSF pool has an unsupported Jobqueue directive")
            if parts[1] != "-J":
                self._arguments.extend(parts[1:])
        self._process = None
        self._monitor = None
        self._close_task = None
        self._files = ExitStack()

    async def _spawn(self):
        fd, filename = tempfile.mkstemp(suffix=".sh", prefix="worker-", dir=self._script_directory)
        self._files.callback(Path(filename).unlink, missing_ok=True)
        with os.fdopen(fd, "w") as script:
            # Invoke the script directly so Jobqueue's configured shebang is used.
            os.fchmod(script.fileno(), 0o700)
            script.write(self.job_script())

        with ExitStack() as startup:
            ack_read, ack_write = os.pipe()
            with os.fdopen(ack_write, "wb", buffering=0):
                ack = await _reader(startup, ack_read)
                out_read, out_write = os.pipe()
                with os.fdopen(out_write, "wb", buffering=0) as output:
                    diagnostics = await _reader(self._files, out_read)
                    name = "hedloom-pool-" + uuid.uuid4().hex
                    self._process = await asyncio.create_subprocess_exec(
                        sys.executable, "-I", "-S", str(_HELPER), str(os.getpid()), str(ack_write),
                        self._bsub, "-I", "-J", name, *self._arguments, filename,
                        pass_fds=(ack_write,), stdin=subprocess.DEVNULL,
                        stdout=output, stderr=subprocess.STDOUT,
                    )
            # Closing the parent's writer lets EOF confirm exec (CLOEXEC).
            try:
                receipt = await asyncio.wait_for(ack.read(), _START_TIMEOUT)
            except asyncio.TimeoutError as error:
                raise TransportError("timed out waiting for bsub ownership acknowledgement") from error
            if receipt != b"bound\n":
                detail = receipt.removeprefix(b"bound\n").decode(errors="replace").strip()
                raise TransportError(f"could not bind or exec bsub: {detail or 'no acknowledgement'}")
        self._monitor = asyncio.create_task(self._watch(diagnostics))

    async def start(self):
        self._launches.failed.pop(self.name, None)
        self._launches.startup_errors.pop(self.name, None)
        self._launches.registered.discard(self.name)
        spawning = asyncio.create_task(self._spawn())
        try:
            await asyncio.shield(spawning)
        except asyncio.CancelledError:
            with suppress(Exception):
                await spawning
            await self.close()
            raise
        except Exception as error:
            detail = f"interactive LSF worker {self.name} could not start: {error}"
            self._launches.startup_errors[self.name] = detail
            await self._stop()
            self._launches.failed[self.name] = detail
        # Running means the ProcessInterface start call has settled. Farm
        # admission and Dask worker registration arrive independently.
        await ProcessInterface.start(self)

    async def _watch(self, reader):
        async def drain():
            tail = b""
            while chunk := await reader.read(_DIAGNOSTIC_LIMIT):
                text = tail + chunk
                admission = _ACCEPTED.search(text)
                if admission and self.job_id is None:
                    self.job_id = admission[1].decode()
                tail = text[-_DIAGNOSTIC_LIMIT:]

        draining = asyncio.create_task(drain())
        try:
            code = await self._process.wait()
            # A local descendant can inherit the output FD. Its closing is
            # neither required to reap the client nor evidence of farm exit.
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.shield(draining), .1)
        finally:
            draining.cancel()
            with suppress(asyncio.CancelledError):
                await draining
        if self._close_task is None:
            stage = "after" if self.name in self._launches.registered else "before"
            admission = f" (LSF job {self.job_id})" if self.job_id else ""
            detail = f"bsub for worker {self.name}{admission} exited with status {code} {stage} registration"
            self._launches.failed[self.name] = detail
            logger.warning("%s", detail)
        self._files.close()

    async def close(self):
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._stop())
        try:
            await asyncio.shield(self._close_task)
        except asyncio.CancelledError:
            await self._close_task
            raise
        await ProcessInterface.close(self)

    async def _stop(self):
        process = self._process
        try:
            if process is not None and process.returncode is None:
                with suppress(ProcessLookupError):
                    process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), _STOP_TIMEOUT)
                except asyncio.TimeoutError:
                    with suppress(ProcessLookupError):
                        process.kill()
                    await asyncio.wait_for(process.wait(), _STOP_TIMEOUT)
            if self._monitor is not None:
                await self._monitor
        finally:
            self._files.close()
            self._launches.failed.setdefault(self.name, f"interactive LSF worker {self.name} closed")
