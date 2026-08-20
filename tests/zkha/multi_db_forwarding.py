#!/usr/bin/env python3
import socket
import sys
import threading
from concurrent.futures import ThreadPoolExecutor


port = int(sys.argv[1])
clients = int(sys.argv[2]) if len(sys.argv) > 2 else 12
requests_per_client = int(sys.argv[3]) if len(sys.argv) > 3 else 40


def command(*parts):
    encoded = [str(part).encode() for part in parts]
    return b"*%d\r\n" % len(encoded) + b"".join(
        b"$%d\r\n%s\r\n" % (len(part), part) for part in encoded
    )


def line(stream):
    value = stream.readline()
    if not value.endswith(b"\r\n"):
        raise RuntimeError("truncated response")
    return value[:-2]


def reply(stream):
    response_type = stream.read(1)
    if response_type == b"+":
        return ("simple", line(stream))
    if response_type == b"-":
        return ("error", line(stream))
    if response_type == b":":
        return ("int", int(line(stream)))
    if response_type == b"$":
        length = int(line(stream))
        if length == -1:
            return ("bulk", None)
        data = stream.read(length)
        if stream.read(2) != b"\r\n":
            raise RuntimeError("bad bulk terminator")
        return ("bulk", data)
    raise RuntimeError(f"unexpected RESP type {response_type!r}")


def verify_one_client_db_switches():
    payload = b"".join(
        [
            command("SELECT", 1),
            command("SET", "zkha:db-switch", "db-one"),
            command("SELECT", 2),
            command("SET", "zkha:db-switch", "db-two"),
            command("SELECT", 1),
            command("GET", "zkha:db-switch"),
            command("SELECT", 2),
            command("GET", "zkha:db-switch"),
        ]
    )
    expected = [
        ("simple", b"OK"),
        ("simple", b"OK"),
        ("simple", b"OK"),
        ("simple", b"OK"),
        ("simple", b"OK"),
        ("bulk", b"db-one"),
        ("simple", b"OK"),
        ("bulk", b"db-two"),
    ]
    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        sock.settimeout(30)
        sock.sendall(payload)
        stream = sock.makefile("rb")
        actual = [reply(stream) for _ in expected]
    if actual != expected:
        raise RuntimeError(f"mixed DB pipeline mismatch: {actual!r} != {expected!r}")


barrier = threading.Barrier(clients)


def run_client(client_index):
    db_id = 1 + client_index % 3
    payload = bytearray(command("SELECT", db_id))
    for request_index in range(requests_per_client):
        key = f"zkha:db-batch:{client_index}:{request_index}"
        payload += command("SET", key, f"db-{db_id}")
        payload += command("GET", key)

    with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
        sock.settimeout(60)
        barrier.wait(timeout=10)
        sock.sendall(payload)
        stream = sock.makefile("rb")
        if reply(stream) != ("simple", b"OK"):
            raise RuntimeError(f"client {client_index} SELECT failed")
        for request_index in range(requests_per_client):
            expected = [("simple", b"OK"), ("bulk", f"db-{db_id}".encode())]
            actual = [reply(stream), reply(stream)]
            if actual != expected:
                raise RuntimeError(
                    f"client {client_index} DB {db_id} mismatch at {request_index}: {actual!r}"
                )


verify_one_client_db_switches()
with ThreadPoolExecutor(max_workers=clients) as executor:
    futures = [executor.submit(run_client, client_index) for client_index in range(clients)]
    for future in futures:
        future.result()

print(f"PASS clients={clients} requests={clients * requests_per_client * 2}")
