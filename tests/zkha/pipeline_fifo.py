#!/usr/bin/env python3
import socket
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

port = int(sys.argv[1])
count = int(sys.argv[2]) if len(sys.argv) > 2 else 250
clients = int(sys.argv[3]) if len(sys.argv) > 3 else 8
disconnect_key = sys.argv[4] if len(sys.argv) > 4 else None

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

barrier = threading.Barrier(clients)

def run_client(client_index):
    payload = bytearray()
    for i in range(count):
        key = f"fifo:{client_index}:{i}"
        payload += command("SET", key, i)
        payload += command("INCR", key)
        payload += command("GET", key)
        payload += command("DEL", key)

    with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
        s.settimeout(60)
        barrier.wait(timeout=10)
        s.sendall(payload)
        f = s.makefile("rb")
        for i in range(count):
            # SET/INCR are forwarded. GET/DEL wait for the forwarded replies,
            # then execute locally through the original dual-active path.
            expected = [("simple", b"OK"), ("int", i + 1), ("bulk", None), ("int", 0)]
            actual = [reply(f) for _ in range(4)]
            if actual != expected:
                raise RuntimeError(f"client {client_index} FIFO mismatch at {i}: {actual!r} != {expected!r}")

with ThreadPoolExecutor(max_workers=clients) as executor:
    futures = [executor.submit(run_client, i) for i in range(clients)]
    for future in futures:
        future.result()

if disconnect_key:
    with socket.create_connection(("127.0.0.1", port), timeout=10) as s:
        s.sendall(command("SET", disconnect_key, "applied"))
        s.shutdown(socket.SHUT_WR)
print(f"PASS clients={clients} commands={clients * count * 4}")
