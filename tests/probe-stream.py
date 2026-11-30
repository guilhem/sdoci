#!/usr/bin/env python3
"""Exercise the direct runtime's private broker in a disposable guest."""

import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time


def runner(*args, **kwargs):
    return subprocess.run(("oci-systemd", *args), check=True, **kwargs)


def session(identity, request):
    digest = hashlib.sha256(identity.encode()).hexdigest()[:40]
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(8)
    client.connect(f"/run/systemd-runner/exec/{digest}.sock")
    send(client, 5, json.dumps(request).encode())
    return client


def send(client, channel, payload):
    client.sendall(struct.pack(">BI", channel, len(payload)) + payload)


def read_frame(stream):
    channel, length = struct.unpack(">BI", stream.read(5))
    return channel, stream.read(length)


def output_through(stream, sentinel):
    output = bytearray()
    while sentinel not in output:
        channel, payload = read_frame(stream)
        if channel != 1:
            raise ValueError(f"unexpected output channel {channel}: {payload!r}")
        output.extend(payload)
    return bytes(output)


def verify(state, scratch):
    image = json.loads((state / "client.json").read_text())["image"]
    identity = "probe-stream"
    logfile = scratch / "stream.log"
    rotated = scratch / "stream.log.rotated"
    config = {
        "id": identity, "sandbox_id": "probe-pod", "name": "stream",
        "image": image, "log_path": str(logfile), "stdin": True,
        "command": ["sh", "-ec", 'while read -r line; do printf "received:%s\\n" "$line"; done'],
    }
    runner("remove", identity)
    with tempfile.NamedTemporaryFile(dir=state, mode="w") as spec:
        json.dump(config, spec)
        spec.flush()
        runner("create", spec.name, stdout=subprocess.DEVNULL)
    try:
        runner("start", identity)
        with session(identity, {"Attach": {"stdin": True, "tty": False}}) as client:
            with client.makefile("rb") as output:
                send(client, 0, b"first\n")
                assert b"received:first\n" in output_through(output, b"received:first\n")
                deadline = time.monotonic() + 2
                while "received:first" not in logfile.read_text():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("the first attached output did not reach the log")
                    time.sleep(0.02)
                os.replace(logfile, rotated)
                runner("reopen-log", identity)
                send(client, 0, b"second\n")
                assert b"received:second\n" in output_through(output, b"received:second\n")
                send(client, 0, b"")
        with session("probe-client", {"Exec": {
            "argv": ["sh", "-ec", "test -t 0; read input; stty size; exit 42"],
            "stdin": True, "tty": True,
        }}) as client:
            with client.makefile("rb") as output:
                send(client, 4, struct.pack(">HH", 125, 45))
                send(client, 0, b"go\n")
                assert b"45 125" in output_through(output, b"45 125")
                while True:
                    channel, payload = read_frame(output)
                    if channel == 3:
                        assert payload == struct.pack(">i", 42)
                        break
        assert "stdout F received:first" in rotated.read_text()
        assert "received:second" not in rotated.read_text()
        assert "stdout F received:second" in logfile.read_text()
    finally:
        runner("remove", identity)
    print("Attached stdin and stdout, CRI rotation, exec TTY resize and exit 42 passed.")


if __name__ == "__main__":
    state = Path("/var/lib/systemd-runner/probe")
    with tempfile.TemporaryDirectory(dir=state) as scratch:
        verify(state, Path(scratch))
