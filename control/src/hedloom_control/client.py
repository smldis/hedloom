"""Synchronous client for trusted servers only."""

import json
import pickle
import socket
from itertools import count
from pathlib import Path
from threading import Lock

from .protocol import LENGTH, MAX_BINARY, frame, length


class RemoteError(Exception):
    def __init__(self, code, message):
        self.code = code
        super().__init__(f"{code}: {message}")


def connect(path, *, timeout=10):
    """Connect to a trusted local server. A timeout does not cancel execution."""
    return Client(path, timeout)


class Client:
    def __init__(self, path, timeout):
        self._ids = count(1)
        self._lock = Lock()
        self._socket = socket.socket(socket.AF_UNIX)
        try:
            self._socket.settimeout(timeout)
            self._socket.connect(str(Path(path)))
        except BaseException:
            self.close()
            raise

    def close(self):
        self._socket.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _read(self, size):
        data = bytearray()
        while len(data) < size:
            part = self._socket.recv(min(size - len(data), 65536))
            if not part:
                raise ConnectionError("Server disconnected. Execution outcome unknown.")
            data.extend(part)
        return data

    def _request(self, op, source="", *, mode="json", scope="request", variables=None):
        with self._lock:
            rid = next(self._ids)
            request = frame(
                {
                    "id": rid,
                    "op": op,
                    "source": source,
                    "mode": mode,
                    "scope": scope,
                    "variables": variables or {},
                }
            )
            try:
                self._socket.sendall(request)
                response = json.loads(self._read(length(self._read(LENGTH.size))))
                if response["id"] != rid:
                    raise ValueError("unexpected reply ID")
                size = response["size"]
                if not 0 <= size <= MAX_BINARY or (size and mode != "pickle"):
                    raise ValueError("unexpected binary payload")
                payload = self._read(size)
            except BaseException:
                # A late reply cannot safely be associated with the next call.
                self.close()
                raise
        if "error" in response:
            raise RemoteError(response["error"], response["message"])
        if mode == "pickle":
            return pickle.loads(payload)
        return response["value"]

    def json(self, source, **options):
        return self._request("eval", source, mode="json", **options)

    def pickle(self, source, **options):
        return self._request("eval", source, mode="pickle", **options)

    def weakref(self, source, **options):
        return self._request("eval", source, mode="weakref", **options)

    def execute(self, source, **options):
        return self._request("exec", source, **options)

    def reset(self):
        return self._request("reset")
