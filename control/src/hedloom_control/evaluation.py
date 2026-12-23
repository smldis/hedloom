"""Per-connection state. The server serializes all access for each client."""

import pickle
from time import monotonic
from uuid import uuid4
from weakref import WeakValueDictionary

from .protocol import error, frame


class ObjectGone(LookupError):
    pass


def describe(exc):
    try:
        return f"{type(exc).__name__}: {exc}"
    except BaseException:  # noqa: BLE001 - custom exception formatting may itself raise
        return type(exc).__name__


class Session:
    def __init__(self, bindings, idle, lifetime):
        self.bindings = bindings
        self.idle = idle
        self.lifetime = lifetime
        self.refs = WeakValueDictionary()
        self.namespace = None
        self.expired = False

    def resolve(self, handle):
        try:
            return self.refs[handle]
        except KeyError:
            raise ObjectGone(handle) from None

    def deadline(self):
        if self.namespace is not None:
            return min(self.created + self.lifetime, self.used + self.idle)

    def expire(self):
        deadline = self.deadline()
        if deadline is not None and monotonic() >= deadline:
            self.namespace = None
            self.expired = True

    def evaluate(self, request):
        rid = request["id"]
        op = request.get("op")
        if op == "reset":
            self.namespace = None
            self.expired = False
            return frame({"id": rid, "value": None})
        mode = request.get("mode", "json")
        scope = request.get("scope", "request")
        source = request.get("source")
        variables = request.get("variables", {})
        if (
            op not in ("eval", "exec")
            or mode not in ("json", "pickle", "weakref")
            or scope not in ("request", "session")
            or not isinstance(source, str)
            or not isinstance(variables, dict)
            or any(
                not k.isidentifier()
                or k in self.bindings
                or k in ("resolve", "result", "__builtins__")
                for k in variables
            )
        ):
            return error(
                rid, "invalid_request", "Invalid operation, mode, scope, source or variables"
            )

        self.expire()
        if scope == "session":
            if self.expired:
                return error(rid, "session_expired", "Reset before using session scope again")
            if self.namespace is None:
                self.namespace = {}
                self.created = monotonic()
            ns = self.namespace
        else:
            ns = {}

        # Owner bindings and inputs are borrowed for this call. Preserve any
        # shadowed session names, and never leak a previous exec result.
        inputs = dict(self.bindings, resolve=self.resolve, **variables)
        saved = {k: ns[k] for k in inputs if k in ns}
        ns.update(inputs)
        ns.pop("result", None)
        try:
            try:
                if op == "eval":
                    value = eval(source, ns)
                else:
                    exec(source, ns)  # noqa: S102 - explicit trusted console
                    value = ns.get("result")
            except ObjectGone as exc:
                return error(rid, "object_gone", describe(exc))
            except BaseException as exc:  # noqa: BLE001 - isolate SystemExit and interrupts
                return error(rid, "execution", describe(exc))

            try:
                if mode == "pickle":
                    return frame({"id": rid}, pickle.dumps(value, protocol=5))
                if mode == "weakref":
                    handle = uuid4().hex
                    self.refs[handle] = value
                    value = handle
                return frame({"id": rid, "value": value})
            except BaseException as exc:  # noqa: BLE001 - isolate SystemExit and interrupts
                return error(rid, "serialization", describe(exc))
        finally:
            ns.pop("result", None)
            for key in inputs:
                ns.pop(key, None)
            ns.update(saved)
            if scope == "session":
                self.used = monotonic()
                self.expire()
