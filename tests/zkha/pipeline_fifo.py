#!/usr/bin/env python3
import socket
import sys

port = int(sys.argv[1])
count = int(sys.argv[2]) if len(sys.argv) > 2 else 1000

def command(*parts):
    encoded = [str(x).encode() for x in parts]
    return b"*%d\r\n" % len(encoded) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in encoded)

def line(f):
    value = f.readline()
    if not value.endswith(b"\r\n"):
        raise RuntimeError("truncated response")
    return value[:-2]

def reply(f):
    t = f.read(1)
    if t == b"+": return ("simple", line(f))
    if t == b"-": return ("error", line(f))
    if t == b":": return ("int", int(line(f)))
    if t == b"$":
        n = int(line(f))
        if n == -1: return ("bulk", None)
        data = f.read(n)
        if f.read(2) != b"\r\n": raise RuntimeError("bad bulk terminator")
        return ("bulk", data)
    raise RuntimeError("unexpected RESP type %r" % t)

payload = bytearray()
for i in range(count):
    payload += command("SET", f"fifo:{i}", i)
    payload += command("INCR", f"fifo:{i}")
    payload += command("GET", f"fifo:{i}")
    payload += command("DEL", f"fifo:{i}")

with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
    s.settimeout(30)
    s.sendall(payload)
    f = s.makefile("rb")
    for i in range(count):
        expected = [("simple", b"OK"), ("int", i + 1), ("bulk", str(i + 1).encode()), ("int", 1)]
        actual = [reply(f) for _ in range(4)]
        if actual != expected:
            raise SystemExit(f"FIFO mismatch at {i}: {actual!r} != {expected!r}")
print("PASS")
