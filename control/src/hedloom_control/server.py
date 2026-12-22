"""Private, explicitly enabled local developer console."""

import asyncio
import atexit
import json
import math
import os
import socket
import tempfile
from collections.abc import Mapping
from concurrent.futures import Future
from pathlib import Path
from threading import Thread
from time import monotonic

from .evaluation import Session, describe
from .protocol import LENGTH, error, length


class _Runs(Mapping):
    def __init__(self, runtime):
        self._active = runtime.active_runs

    def __getitem__(self, key):
        return self._active()[key]

    def __iter__(self):
        return iter(self._active())

    def __len__(self):
        return len(self._active())

    def items(self):
        return self._active().items()

    def values(self):
        return self._active().values()


def attach(runtime, *, bindings=None, **options):
    """Expose a runtime with active_runs(), without importing its implementation."""
    return serve(bindings=dict(bindings or {}, runtime=runtime, runs=_Runs(runtime)), **options)


def serve(*, bindings, path=None, workers=4, idle=900, lifetime=7200):
    """Allow trusted local clients to execute Python with this process's privileges."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    if not all(math.isfinite(x) and x > 0 for x in (idle, lifetime)):
        raise ValueError("session timeouts must be positive finite seconds")
    if {"resolve", "result", "__builtins__"}.intersection(bindings):
        raise ValueError("reserved binding")
    return Server(dict(bindings), path, workers, idle, lifetime)


class Server:
    def __init__(self, bindings, path, workers, idle, lifetime):
        self._path = path
        self._settings = (bindings, idle, lifetime)
        self._limit = workers
        self._busy = 0
        self._clients = set()
        self._ready = Future()
        self._thread = Thread(target=self._run, name="hedloom-control", daemon=True)
        self._thread.start()
        self._ready.result()
        atexit.register(self.close)

    def status(self):
        return {
            "running": self._thread.is_alive(),
            "clients": len(self._clients),
            "busy": self._busy,
            "workers": self._limit,
        }

    def close(self):
        if self._thread.is_alive():
            try:
                self._loop.call_soon_threadsafe(self._stop.set)
            except RuntimeError:
                pass  # concurrent close
            self._thread.join()
        atexit.unregister(self.close)
        self._settings = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _run(self):
        try:
            asyncio.run(self._listen())
        except BaseException as exc:
            if self._ready.done():
                raise
            self._ready.set_exception(exc)

    async def _listen(self):
        self._loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        private = self._path is None
        if private:
            try:
                directory = Path(
                    tempfile.mkdtemp(prefix="hedloom-", dir=os.getenv("XDG_RUNTIME_DIR") or "/tmp")
                )
            except OSError:
                directory = Path(tempfile.mkdtemp(prefix="hedloom-", dir="/tmp"))
            self.socket_path = directory / "control.sock"
        else:
            self.socket_path = Path(self._path).absolute()
            directory = self.socket_path.parent
        identity = None
        try:
            info = directory.stat()
            if info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise PermissionError("use a private directory owned by the current user (0700)")
            with socket.socket(socket.AF_UNIX) as sock:
                # Bind directly so an existing listener or stale file is never replaced.
                sock.bind(str(self.socket_path))
                identity = self.socket_path.lstat()
                self.socket_path.chmod(0o600)
                listener = await asyncio.start_unix_server(self._client, sock=sock)
                async with listener:
                    self._ready.set_result(None)
                    await self._stop.wait()
                    listener.close()
                    for task in tuple(self._clients):
                        task.cancel()
                    await asyncio.gather(*self._clients, return_exceptions=True)
        finally:
            try:
                if identity and os.path.samestat(identity, self.socket_path.lstat()):
                    self.socket_path.unlink()
            except FileNotFoundError:
                pass
            if private:
                try:
                    directory.rmdir()
                except OSError:
                    pass

    async def _client(self, reader, writer):
        task = asyncio.current_task()
        self._clients.add(task)
        session = Session(*self._settings)
        try:
            while True:
                deadline = session.deadline()
                delay = None if deadline is None else max(0, deadline - monotonic())
                try:
                    header = await asyncio.wait_for(reader.readexactly(LENGTH.size), delay)
                except TimeoutError:
                    session.expire()
                    continue
                data = await asyncio.wait_for(reader.readexactly(length(header)), 10)
                request = json.loads(data)
                if (
                    not isinstance(request, dict)
                    or type(request.get("id")) is not int
                    or request.get("size", 0) != 0
                ):
                    raise ValueError("expected an integer ID and JSON input only")
                reply = await self._evaluate(session, request)
                writer.write(reply)
                del reply, request, data
                await asyncio.wait_for(writer.drain(), 10)
        except (ValueError, RecursionError) as exc:
            writer.write(error(None, "protocol", describe(exc)))
        except (asyncio.IncompleteReadError, OSError):
            writer.transport.abort()
        finally:
            self._clients.discard(task)
            # Never wait for a disconnected or stalled reader during shutdown.
            if self._stop.is_set():
                writer.transport.abort()
            else:
                writer.close()

    async def _evaluate(self, session, request):
        if self._busy >= self._limit:
            return error(request["id"], "busy", "All workers are occupied")
        future = self._loop.create_future()

        def complete(reply):
            self._busy -= 1
            if not future.done():
                future.set_result(reply)

        def evaluate():
            try:
                reply = session.evaluate(request)
            except BaseException as exc:  # noqa: BLE001 - always complete the worker slot
                reply = error(request["id"], "internal", describe(exc))
            try:
                self._loop.call_soon_threadsafe(complete, reply)
            except RuntimeError:
                pass  # server closed during evaluation

        # A stuck evaluation must not hold interpreter shutdown hostage.
        # Admit at most the configured number, without an unbounded queue.
        self._busy += 1
        try:
            Thread(target=evaluate, name="control-eval", daemon=True).start()
        except RuntimeError as exc:
            self._busy -= 1
            return error(request["id"], "busy", describe(exc))
        return await future
