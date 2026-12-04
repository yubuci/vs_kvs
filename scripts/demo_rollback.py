"""
Demo for the report (Level 4, section 4.4.1): a write is rolled back when the other owner is full.

Three servers with two copies per key are started on ports 5500-5502 (own ports, so a running
cluster on 5000-5002 is not disturbed). Then:
  1. Server B is filled to 256 entries with keys owned by B and C only (A stays empty).
  2. A NEW key owned by A and B is written to A. A stores it, copies it to B, B answers
     ERR FULL, so A takes its write back and answers ERR FULL. GET on A: NOT_FOUND.
  3. An EXISTING key on the full server B is updated: OK (an update needs no new slot).

Run (from the repository root):
    python -m scripts.demo_rollback
"""

import json
import os
import subprocess
import sys
import tempfile
import time

from client.client import KVClient, KVError
from common.protocol import MAX_KEYS
from common.ring import HashRing

HOST = "127.0.0.1"
PORTS = [5500, 5501, 5502]
A, B, C = PORTS


def node(port):
    return f"{HOST}:{port}"


def ask(port, line):
    with KVClient(HOST, port, timeout=2.0) as c:
        return c.send_command(line)


def show(port, line):
    answer = ask(port, line)
    print(f"  {port} <- {line:<28} -> {answer}")
    return answer


def wait_ready():
    end = time.monotonic() + 20
    while time.monotonic() < end:
        try:
            if all(ask(p, "GET probe") != "ERR SYNCING" for p in PORTS):
                return
        except KVError:
            pass
        time.sleep(0.2)
    raise SystemExit("servers did not start")


def main():
    config = {"placement": "ring", "vnodes": 50, "replicas": 2,
              "servers": [{"host": HOST, "port": p} for p in PORTS]}
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(config, f)
    procs = [subprocess.Popen([sys.executable, "-m", "server.server", "--port", str(p), "--cluster", path],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) for p in PORTS]
    try:
        wait_ready()
        ring = HashRing([node(p) for p in PORTS])
        owners = lambda key: set(ring.nodes_for(key, 2))

        print(f"Demo: Rücknahme eines Schreibvorgangs (Level 4, je Schlüssel 2 Kopien)")
        print(f"Server A = {A}, B = {B}, C = {C}\n")
        print(f"1. B wird mit Schlüsseln gefüllt, die nur B und C gehören:")
        fill = (k for k in (f"voll{i}" for i in range(100_000)) if owners(k) == {node(B), node(C)})
        first_fill = None
        while ask(B, "STATS") != f"STATS {MAX_KEYS}":
            key = next(fill)
            first_fill = first_fill or key
            ask(C, f"SET {key} x")
        for p in PORTS:
            show(p, "STATS")

        key = next(k for k in (f"neu{i}" for i in range(100_000)) if owners(k) == {node(A), node(B)})
        print(f"\n2. Neuer Schlüssel \"{key}\" (Besitzer A und B) wird an A geschrieben:")
        show(A, f"SET {key} wert")
        show(A, f"GET {key}")
        show(A, "STATS")

        print(f"\n3. Ein vorhandener Schlüssel auf dem vollen Server B wird aktualisiert:")
        show(C, f"SET {first_fill} neu")
        show(B, f"GET {first_fill}")
    finally:
        for p in procs:
            p.kill()
            p.wait()
        os.remove(path)


if __name__ == "__main__":
    main()
