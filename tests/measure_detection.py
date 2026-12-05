"""
Failure detection time and false alarms (Level 5, Öğrenci1).

Part 1, detection time: three real servers with self-healing. One server is killed (a crash:
the process ends at once, all its connections close). The other two servers log the moment
their FailureDetector marks it down ("failure detector: 127.0.0.1:5001 down (t=...)"). The
detection time is that moment minus the moment of the kill. Both observers count, so 10
repetitions give 20 values. After each repetition the server is started again and the script
waits until both others report it up again. The victim rotates over the three servers.

Expected (plan section 7): with PING every 0.5 s, 3 misses and a 0.3 s timeout,
    at least 2 x 0.5 s           (the kill happens just before a PING)
    at most  3 x 0.5 s + 0.3 s   (the kill happens just after a PING; last miss waits the timeout)
so about 1.0-1.8 s. A crashed process refuses connections at once on Linux; on Windows a refused
connection takes about 2 s, but the 0.3 s connect timeout caps it.

Part 2, false alarms: 300 client threads send requests to the three servers as fast as they
can for 60 s. A "down" logged by any server during that time is a false alarm (nobody crashed).

The observers' timestamps (time.time() in the server processes) and the kill time (time.time()
here) come from the same clock because everything runs on one machine.

Run (from the repository root):
    python -m tests.measure_detection                          # 10 repetitions + 60 s load
    python -m tests.measure_detection --reps 3 --load-seconds 0  # quick check
    python -m tests.measure_detection --csv detection.csv
"""

import argparse
import csv
import json
import os
import random
import re
import statistics
import subprocess
import sys
import tempfile
import threading
import time

from client.client import KVClient, KVError

HOST = "127.0.0.1"
EVENT = re.compile(r"failure detector: ([\d.]+):(\d+) (up|down) \(t=([\d.]+)\)")
INTERVAL, MISSES, TIMEOUT = 0.5, 3, 0.3          # the server's defaults (server/heartbeat.py)


class Server:
    """One server process; a reader thread collects the failure-detector events of its log."""

    def __init__(self, port, cluster_file, events, lock):
        self.port = port
        self.cluster_file = cluster_file
        self.events = events             # shared list of (observer, peer, state, t)
        self.lock = lock
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            [sys.executable, "-u", "-m", "server.server", "--port", str(self.port),
             "--cluster", self.cluster_file],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, encoding="utf-8",
            errors="replace")
        threading.Thread(target=self._read, args=(self.proc,), daemon=True).start()

    def _read(self, proc):
        for line in proc.stderr:
            m = EVENT.search(line)
            if m:
                with self.lock:
                    self.events.append((self.port, int(m.group(2)), m.group(3), float(m.group(4))))

    def kill(self):
        self.proc.kill()                 # crash: no clean shutdown
        self.proc.wait()

    def ping(self):
        try:
            with KVClient(HOST, self.port, timeout=1.0) as c:
                return c.send_command(f"PING {self.port}") == "PONG"
        except KVError:
            return False


def wait_until(predicate, limit, step=0.02):
    end = time.monotonic() + limit
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(step)
    return False


def events_since(events, lock, t0, peer, state):
    with lock:
        return [(obs, t) for obs, p, s, t in events if p == peer and s == state and t >= t0]


def measure_detection(servers, events, lock, reps):
    rows = []
    for rep in range(reps):
        victim = servers[rep % len(servers)]
        others = [s for s in servers if s is not victim]
        # Random phase relative to the PINGs. A fixed pause would lock the kill to the PING rhythm
        # (the "up" event that ended the last repetition happened at a PING): then only the two
        # extremes 1.0 s and 1.5 s appear instead of the whole range.
        time.sleep(random.uniform(1.0, 1.0 + INTERVAL))
        t_kill = time.time()
        victim.kill()
        if not wait_until(lambda: len(events_since(events, lock, t_kill, victim.port, "down")) >= 2, 15):
            raise SystemExit(f"repetition {rep + 1}: not both observers reported {victim.port} down")
        for obs, t in sorted(events_since(events, lock, t_kill, victim.port, "down")):
            rows.append({"rep": rep + 1, "victim": victim.port, "observer": obs,
                         "seconds": round(t - t_kill, 3)})
        t_restart = time.time()
        victim.start()
        if not wait_until(lambda: len(events_since(events, lock, t_restart, victim.port, "up")) >= 2, 20):
            raise SystemExit(f"repetition {rep + 1}: {victim.port} was not reported up again")
        print(f"  repetition {rep + 1:2d}: killed {victim.port}, detected after "
              + ", ".join(f"{r['seconds']:.2f} s ({r['observer']})" for r in rows[-2:]))
    return rows


def measure_false_alarms(servers, events, lock, seconds, clients):
    stop = threading.Event()
    done = [0] * clients
    failed = [0] * clients

    def work(i):
        port = servers[i % len(servers)].port
        c = KVClient(HOST, port, timeout=5.0)
        n = 0
        while not stop.is_set():
            try:
                c.send_command(f"SET load{i}_{n % 20} x" if n % 4 == 0 else f"GET load{i}_{n % 20}")
                done[i] += 1
            except KVError:
                failed[i] += 1
            n += 1
        c.close()

    t0 = time.time()
    threads = [threading.Thread(target=work, args=(i,), daemon=True) for i in range(clients)]
    for t in threads:
        t.start()
    time.sleep(seconds)
    stop.set()
    for t in threads:
        t.join(timeout=10)
    with lock:
        alarms = [(obs, p, t - t0) for obs, p, s, t in events if s == "down" and t >= t0]
    return {"seconds": seconds, "clients": clients, "requests": sum(done),
            "failed_requests": sum(failed), "false_alarms": alarms}


def main():
    parser = argparse.ArgumentParser(description="Level 5: failure detection time and false alarms")
    parser.add_argument("--reps", type=int, default=10, help="kills (default 10)")
    parser.add_argument("--base-port", type=int, default=5300, help="first port (default 5300)")
    parser.add_argument("--load-seconds", type=int, default=60, help="false-alarm test, 0 = skip")
    parser.add_argument("--clients", type=int, default=300, help="client threads in the load test")
    parser.add_argument("--csv", default=None, help="write the detection times to this file")
    parser.add_argument("--seed", type=int, default=None, help="random seed for the kill moments")
    args = parser.parse_args()
    random.seed(args.seed)

    ports = [args.base_port + i for i in range(3)]
    config = {"placement": "ring", "vnodes": 50, "replicas": 2, "self_healing": True,
              "servers": [{"host": HOST, "port": p} for p in ports]}
    fd, cluster_file = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(config, f)

    events, lock = [], threading.Lock()
    servers = [Server(p, cluster_file, events, lock) for p in ports]
    try:
        for s in servers:
            s.start()
        if not wait_until(lambda: all(s.ping() for s in servers), 15, step=0.1):
            raise SystemExit("servers did not answer PING (self-healing on?)")
        time.sleep(2 * INTERVAL * MISSES)                 # let the detectors settle

        print(f"Detection time: {args.reps} kills, PING every {INTERVAL} s, {MISSES} misses, "
              f"timeout {TIMEOUT} s")
        rows = measure_detection(servers, events, lock, args.reps)
        values = [r["seconds"] for r in rows]
        lo, hi = (MISSES - 1) * INTERVAL, MISSES * INTERVAL + TIMEOUT
        print(f"\n  {len(values)} values: median {statistics.median(values):.2f} s, "
              f"min {min(values):.2f} s, max {max(values):.2f} s")
        print(f"  expected range {lo:.1f}-{hi:.1f} s; outside: "
              f"{sum(1 for v in values if not lo - 0.1 <= v <= hi + 0.2)}")
        if args.csv:
            with open(args.csv, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=["rep", "victim", "observer", "seconds"])
                w.writeheader()
                w.writerows(rows)
            print(f"  written: {args.csv}")

        if args.load_seconds > 0:
            print(f"\nFalse alarms: {args.clients} clients, {args.load_seconds} s")
            r = measure_false_alarms(servers, events, lock, args.load_seconds, args.clients)
            print(f"  requests: {r['requests']} ({r['requests'] / r['seconds']:.0f}/s), "
                  f"failed: {r['failed_requests']}")
            print(f"  false alarms (down without a crash): {len(r['false_alarms'])}")
            for obs, peer, t in r["false_alarms"]:
                print(f"    {obs} reported {peer} down after {t:.1f} s")
    finally:
        for s in servers:
            if s.proc is not None and s.proc.poll() is None:
                s.kill()
        os.remove(cluster_file)


if __name__ == "__main__":
    main()