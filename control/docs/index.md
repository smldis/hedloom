# Hedloom Control

**Trusted local developers only.** A connection grants arbitrary Python
execution in the owner process. Any process with access to the socket can
change live objects, read credentials or terminate the process. Use a private
account, never forward the socket and only request pickle from a trusted server.
This experimental interface may change.

## Attach from IPython

Install `python -m pip install ./control` from the repository root in the
owner and client environments. The package has no third-party dependencies.
With an existing Hedloom runtime, run these lines in the owner's prompt.

```python
from hedloom_control import attach

server = attach(live)
print(server.socket_path)
```

Continue submitting with `live.submit(...)`. The prompt, runtime controller
and socket listener operate independently. Start a second Python process
and paste the printed path at the input prompt.

```python
from hedloom_control import connect

client = connect(input("Socket path? "))
ids = client.json("list(runs)")
print(ids)
```

Choose an active submission ID. Keep the receipt in an owner variable if
you want to inspect it after completion.

```python
key = input("Submission ID? ")
handle = client.weakref("runs[key]", variables={"key": key})
args = {"h": handle}
progress = client.execute(
    """
s = resolve(h).snapshot()
result = [s.state, s.completed, s.total]
""",
    variables=args,
)
print(progress)
```

To request a stop intentionally, use the same connection.

```python
changed = client.json("resolve(h).stop()", variables=args)
state = client.json("resolve(h).snapshot().state", variables=args)
```

A true return means the request changed. Check again for a terminal state.
A receipt can disappear from `runs` between calls. Use `runtime.active_runs()`
for a single mapping snapshot. Keys are submission IDs, available before
a durable run ID exists. A saved mapping itself retains receipts.

Close the client with `client.close()`. In IPython, `server.status()` reports
listener, connection and worker activity. Use `server.close()` to detach.
The owner closes its runtime separately. Both endpoint objects support
context managers. Exiting the owner process ends the server.

## Bindings and lifetimes

Use `serve(bindings={"name": obj})` for any application or
`attach(live, bindings={"name": obj})` for extra objects alongside
`runtime` and the live `runs` mapping. The server copies the binding names
once and retains their values until shutdown. It does not import IPython
or expose prompt variables automatically. Try the
[standalone example](../examples/local.py) with two processes.

The client methods `json`, `pickle` and `weakref` evaluate an expression.
`execute` runs statements and returns the current call's `result`, defaulting
to None. It accepts a `mode` of `json` (default), `pickle` or `weakref`.
Pass JSON variables separately from source. They temporarily shadow local
names. Owner bindings, `resolve`, `__builtins__` and `result` are reserved.

- JSON works for simple values. Extract fields from a run snapshot.
- Pickle transfers a copy. Both environments need compatible definitions.
- Weak handles belong to one connection. Use `resolve(handle)` in Python.
  An object without another owner can disappear immediately. A missing
  handle returns `object_gone`. Some types cannot be weakly referenced.

Calls use a fresh namespace by default. Choose `scope="session"` explicitly
on each persistent call. Assignments there keep objects alive.

```python
client.execute("saved = resolve(h).snapshot()", variables=args, scope="session")
print(client.json("saved.completed", scope="session"))
client.reset()
```

Reset clears session variables and preserves connection handles. Disconnect
releases connection state once outstanding work finishes. Session bindings
expire after 900 seconds idle or 7200 seconds total by default. Configure
`idle` and `lifetime` in seconds on the server. After `session_expired`, call
`reset()` before using session scope. Expiry cannot undo mutations, reclaim
externally retained objects or interrupt running Python.

## Operations and failure modes

The server creates a private directory under the runtime directory or
`/tmp`. For `path=...`, supply an unused Unix socket path inside a directory
owned by the current user with mode 0700. Shutdown removes the socket.
After abrupt process death, verify ownership and liveness before cleaning up.

One client serializes its requests. Up to four evaluations run concurrently
by default (configure `workers`). Excess calls receive `busy`. Worker threads
run ordinary Python without IPython magics or top-level await. Use thread-safe
application methods. Blocking code occupies a worker and code holding the GIL
can stall the process. Shutdown cannot forcibly stop a running evaluation.

Messages have a four-byte big-endian JSON byte length, a UTF-8 envelope
(up to 1 MiB) and, for pickle replies, up to 64 MiB of binary data indicated
by `size`. Limits apply to transfer, not the memory used during evaluation.
The server accepts JSON input only.

Inspect `RemoteError.code` to distinguish execution and serialization errors.
An operation may have taken effect before either error. No representation
fallback or retry is automatic. A socket timeout (10 seconds by default,
set with `connect(path, timeout=...)`) closes the client. Reconnect and verify
the actual state before repeating an action.
