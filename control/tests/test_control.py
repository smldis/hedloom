import gc
import json
import socket
import time
import weakref
from pathlib import Path
from threading import Event

import pytest
from hedloom_control import RemoteError, connect, serve
from hedloom_control.protocol import LENGTH, MAX_JSON


class Item:
    pass


def eventually(check):
    end = time.monotonic() + 3
    while not check():
        assert time.monotonic() < end
        time.sleep(0.01)


@pytest.mark.parametrize("scope", ["session", "request"])
def test_modes_and_references(scope):
    bindings = {"objects": [Item()]}
    with (
        serve(bindings=bindings) as server,
        connect(server.socket_path) as c,
        connect(server.socket_path) as other,
    ):
        assert c.json("x + 1", scope=scope, variables={"x": 2}) == 3
        assert c.pickle("set(range(30000))", scope=scope) == set(range(30000))
        key = c.weakref("objects[0]", scope=scope)
        assert c.json("resolve(k) is objects[0]", variables={"k": key})
        with pytest.raises(RemoteError, match="object_gone"):
            other.json("resolve(k)", variables={"k": key})
        bindings["objects"].clear()
        gc.collect()
        with pytest.raises(RemoteError, match="object_gone"):
            c.json("resolve(k)", variables={"k": key})
        with pytest.raises(RemoteError, match="serialization"):
            c.weakref("42")


def test_namespace_isolation_and_reset():
    with (
        serve(bindings={}) as server,
        connect(server.socket_path) as c,
        connect(server.socket_path) as d,
    ):
        assert c.execute("x = result = 5", scope="session") == 5
        assert c.execute("pass", scope="session") is None
        assert c.json("x", scope="session", variables={"x": 10}) == 10
        assert c.json("x", scope="session") == 5
        assert not c.json("'x' in globals()")
        assert not d.json("'x' in globals()", scope="session")
        c.reset()
        assert not c.json("'x' in globals()", scope="session")


@pytest.mark.parametrize("reason", ["disconnect", "reset", "idle", "lifetime", "error"])
def test_cleanup(reason):
    refs = []
    opts = {reason: 0.15} if reason in ("idle", "lifetime") else {}
    bindings = {"track": lambda obj: refs.append(weakref.ref(obj)), "Item": Item}
    with serve(bindings=bindings, **opts) as server, connect(server.socket_path) as c:
        src = "x = Item()\ntrack(x)"
        if reason == "error":
            with pytest.raises(RemoteError, match="execution"):
                c.execute(src + "\nraise RuntimeError()")
        else:
            c.execute(src, scope="session")
            assert refs[0]() is not None
            if reason == "disconnect":
                c.close()
            elif reason == "reset":
                c.reset()
            elif reason == "lifetime":
                with pytest.raises(RemoteError, match="session_expired"):
                    for _ in range(100):
                        time.sleep(0.01)
                        c.json("1", scope="session")
        eventually(lambda: refs[0]() is None)
        if reason in ("idle", "lifetime"):
            with pytest.raises(RemoteError, match="session_expired"):
                c.json("1", scope="session")
            c.reset()
            assert c.json("1", scope="session") == 1


def test_failed_serialization_does_not_repeat_side_effect():
    log = []
    with serve(bindings={"log": log}) as server, connect(server.socket_path) as c:
        with pytest.raises(RemoteError, match="serialization"):
            c.json("(log.append(1), object())")
        with pytest.raises(RemoteError, match="invalid_request"):
            c.execute("log.append(2)", mode="other")
        with pytest.raises(RemoteError, match="execution"):
            c.execute("raise SystemExit")
        assert c.json("log") == [1]


def test_busy_timeout_and_shutdown():
    gate = Event()
    try:
        with (
            serve(bindings={"gate": gate}, workers=2) as server,
            connect(server.socket_path) as observer,
        ):
            for _ in range(2):
                with connect(server.socket_path, timeout=0.1) as c:
                    assert observer.json("1") == 1
                    with pytest.raises(TimeoutError):
                        c.json("gate.wait(5)")
            with pytest.raises(RemoteError, match="busy"):
                observer.json("2")
        assert not gate.is_set()
        assert not server.status()["running"]
    finally:
        gate.set()


def test_socket_cleanup_and_protocol(monkeypatch):
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/does/not/exist")
    with serve(bindings={}) as server:
        path = server.socket_path
        assert path.stat().st_mode & 0o777 == 0o600
        assert path.parent.stat().st_mode & 0o777 == 0o700
        with pytest.raises(OSError):
            serve(bindings={}, path=path)
        with socket.socket(socket.AF_UNIX) as raw:
            raw.connect(str(path))
            raw.sendall(LENGTH.pack(MAX_JSON + 1))
            (length,) = LENGTH.unpack(raw.recv(4, socket.MSG_WAITALL))
            assert json.loads(raw.recv(length, socket.MSG_WAITALL))["error"] == "protocol"
        with connect(path) as c:
            assert c.pickle("42") == 42
    server.close()
    assert not path.exists()
    assert not path.parent.exists()
    with pytest.raises(PermissionError):
        serve(bindings={}, path=Path("/tmp/unsafe.sock"))


def test_slow_reader_does_not_block_another_client_or_shutdown():
    from hedloom_control.protocol import frame

    with socket.socket(socket.AF_UNIX) as slow:
        slow.settimeout(3)
        with serve(bindings={}, workers=1) as server:
            slow.connect(str(server.socket_path))
            slow.sendall(
                frame({"id": 1, "op": "eval", "mode": "pickle", "source": "bytes(4_000_000)"})
            )
            assert slow.recv(4, socket.MSG_WAITALL)
            with connect(server.socket_path) as other:
                assert other.json("21 * 2") == 42
        assert not server.socket_path.exists()


def test_explicit_socket_path_preserves_replacement():
    with serve(bindings={}) as owner:
        path = owner.socket_path.with_name("another.sock")
        with serve(path=path, bindings={}) as server:
            assert server.socket_path == path
            path.unlink()
            path.write_text("replacement")
        assert path.read_text() == "replacement"
        path.unlink()


def test_detach_releases_owner_bindings():
    item = Item()
    ref = weakref.ref(item)
    with serve(bindings={"item": item}) as server:
        del item
        with connect(server.socket_path) as c:
            c.execute("saved = item", scope="session")
            assert ref() is not None
    gc.collect()
    assert ref() is None


def test_server_can_run_without_sibling_packages():
    import subprocess
    import sys

    # Ignore all installed packages and the enclosing workspace.
    source = Path(__file__).resolve().parents[1] / "src"
    code = """
import sys
sys.path.insert(0, sys.argv[1])
from hedloom_control import serve, connect
with serve(bindings={'x': 21}) as s, connect(s.socket_path) as c:
    assert c.json('2 * x') == 42
"""
    subprocess.run([sys.executable, "-IS", "-c", code, str(source)], check=True, timeout=10)
