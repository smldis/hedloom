"""One length-prefixed JSON envelope followed by optional raw pickle bytes."""

import json
import struct

LENGTH = struct.Struct("!I")
MAX_JSON = 1024 * 1024
MAX_BINARY = 64 * 1024 * 1024


def frame(message, binary=b""):
    if len(binary) > MAX_BINARY:
        raise ValueError("pickle exceeds 64 MiB")
    data = json.dumps(dict(message, size=len(binary)), allow_nan=False).encode()
    if len(data) > MAX_JSON:
        raise ValueError("JSON exceeds 1 MiB")
    return LENGTH.pack(len(data)) + data + binary


def length(header):
    (n,) = LENGTH.unpack(header)
    if not 0 < n <= MAX_JSON:
        raise ValueError("invalid envelope length")
    return n


def error(request_id, code, message):
    return frame({"id": request_id, "error": code, "message": message[:2048]})
