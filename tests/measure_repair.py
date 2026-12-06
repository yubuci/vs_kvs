"""
Self-repair time and capacity limit (Level 5, Öğrenci3; plan section 7).

Part 1, repair time: three real servers with self-healing, 200 keys. One server is killed (a
crash: the process ends at once). Measured from the kill:

    detection   first survivor whose FailureDetector logs "<victim> down"
    election    only when the leader was killed: a survivor logs "leader oldum" (new leader)
    view        first survivor that applies a view without the victim
    repaired    the last survivor logs "repair done" for that view
    two copies  from OUTSIDE: every key that lived on the victim is readable (VALUE) on BOTH
                survivors. This is the number for the report; the log times explain it.

10 repetitions with a follower as victim and 10 with the leader. After each repetition the
victim is started again and the script waits until it serves its own keys (rejoin), so every
repetition starts from three servers that hold every key twice.

Why "two copies" checks with GET and not with STATS: there is no cleanup yet (plan 9, shared
task), so after a rejoin the survivors still hold keys they no longer own; STATS 200 / 200 could
already be true before the repair. A GET only returns VALUE if the server holds the key AND owns
it in its current view, i.e. after the view change and after the repair.

Part 2, capacity (--full-keys 300): a new cluster with 300 keys (3 servers x ~200 copies), one
server killed. The two survivors would each need 300 keys but stop at 256: the rest stays on
one copy (counted as "full" in the repair, expected 2 x 44 = 88 REPLs refused).

Timestamps: the servers log time.time() (t=...), the script uses time.time(); same clock because
everything runs on one machine. "leader oldum" has no t=, its arrival time on the pipe is used.

Expected (plan 7): detection ~1.5-2 s, follower down -> two copies ~1.5-2.5 s, leader down ->
new leader ~1.5-3 s, two copies ~3-5 s.

Run (from the repository root):
    python -m tests.measure_repair                        # 10 + 10 repetitions, capacity part
    python -m tests.measure_repair --reps 2 --full-keys 0 # quick check
    python -m tests.measure_repair --csv docs/messung_selbstheilung.csv   # for plot_figures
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
from common.protocol import parse_leader
from common.ring import make_owners, node_id

HOST = "127.0.0.1"
VNODES = 50
PATTERNS = {
    "down": re.compile(r"failure detector: [\d.]+:(\d+) down \(t=([\d.]+)\)"),
    "leader": re.compile(r"term (\d+): leader oldum"),
    "view": re.compile(r"view (\d+) applied: \[([\d, ]*)\].*\(t=([\d.]+)\)"),
    "repair": re.compile(r"repair done for view (\d+): sent (\d+), full (\d+), down (\d+) .*\(t=([\d.]+)\)"),
}


class Server:
    """One server process; a reader thread turns its log lines into events."""

    def __init__(self, port, cluster_file, events, lock):
        self.port = port
        self.cluster_file = cluster_file
        self.events = events             # shared list of dicts: {"server", "kind", "t", ...}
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
            arrived = time.time()
            event = parse_event(line, arrived)
            if event:
                event["server"] = self.port
                with self.lock:
                    self.events.append(event)

    def kill(self):
        self.proc.kill()
        self.proc.wait()

    def alive(self):
        return self.proc is not None and self.proc.poll() is None


def parse_event(line, arrived):
    m = PATTERNS["down"].search(line)
    if m:
        return {"kind": "down", "peer": int(m.group(1)), "t": float(m.group(2))}
    m = PATTERNS["leader"].search(line)
    if m:
        return {"kind": "leader", "term": int(m.group(1)), "t": arrived}
    m = PATTERNS["view"].search(line)
    if m:
        members = [int(p) for p in m.group(2).replace(" ", "").split(",") if p]
        return {"kind": "view", "view_id": int(m.group(1)), "members": members, "t": float(m.group(3))}
    m = PATTERNS["repair"].search(line)
    if m:
        return {"kind": "repair", "view_id": int(m.group(1)), "sent": int(m.group(2)),
                "full": int(m.group(3)), "failed": int(m.group(4)), "t": float(m.group(5))}
    return None


def wait_until(predicate, limit, step=0.02):
    end = time.monotonic() + limit
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(step)
    return False


def ask(port, line, timeout=2.0):
    try:
        with KVClient(HOST, port, timeout=timeout) as c:
            return c.send_command(line)
    except KVError:
        return None


class Cluster:
    def __init__(self, ports):
        self.ports = ports
        self.nodes = [node_id(HOST, p) for p in ports]
        self.events, self.lock = [], threading.Lock()
        config = {"placement": "ring", "vnodes": VNODES, "replicas": 2, "self_healing": True,
                  "servers": [{"host": HOST, "port": p} for p in ports]}
        fd, self.cluster_file = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(config, f)
        self.servers = {p: Server(p, self.cluster_file, self.events, self.lock) for p in ports}
        self.keys = {}

    def start(self):
        for s in self.servers.values():
            s.start()
        if not wait_until(lambda: all(ask(p, f"PING {p}") == "PONG" for p in self.ports), 15, 0.1):
            raise SystemExit("servers did not answer PING (self-healing on?)")

    def stop(self):
        for s in self.servers.values():
            if s.alive():
                s.kill()
        os.remove(self.cluster_file)

    def owners(self, ports):
        ids = [n for n in self.nodes if int(n.rsplit(":", 1)[1]) in ports]
        return make_owners("ring", ids, min(2, len(ids)), VNODES)

    def leader(self):
        """The leader every alive server agrees on, else None."""
        seen = {parse_leader(ask(p, "LEADER") or "") for p in self.ports if self.servers[p].alive()}
        if len(seen) == 1:
            parsed = seen.pop()
            if parsed and parsed[1] is not None and self.servers[parsed[1]].alive():
                return parsed[1]
        return None

    def write(self, n):
        owners = self.owners(self.ports)
        refused = 0
        for i in range(n):
            k, v = f"m{i}", f"v{i}"
            port = int(owners(k)[0].rsplit(":", 1)[1])
            answer = ask(port, f"SET {k} {v}", timeout=5.0)
            if answer == "OK":
                self.keys[k] = v
            else:
                refused += 1
        return refused

    def readable_on(self, keys, ports):
        """Keys that EVERY port in ports returns with the right value."""
        clients = {p: KVClient(HOST, p, timeout=2.0) for p in ports}
        ok = []
        try:
            for k in keys:
                good = True
                for p in ports:
                    try:
                        good = clients[p].send_command(f"GET {k}") == f"VALUE {self.keys[k]}"
                    except KVError:
                        good = False
                    if not good:
                        break
                if good:
                    ok.append(k)
        finally:
            for c in clients.values():
                c.close()
        return ok

    def events_since(self, t0, kind):
        with self.lock:
            return [e for e in self.events if e["kind"] == kind and e["t"] >= t0]


def measure_repetition(cluster, victim, kind, rep):
    survivors = [p for p in cluster.ports if p != victim]
    full = cluster.owners(cluster.ports)
    affected = [k for k in cluster.keys if node_id(HOST, victim) in full(k)]

    time.sleep(random.uniform(1.0, 1.5))           # random phase relative to PING / LEAD
    t_kill = time.time()
    cluster.servers[victim].kill()
    if not wait_until(lambda: len(cluster.readable_on(affected, survivors)) == len(affected), 20, 0.02):
        raise SystemExit(f"repetition {rep}: keys of {victim} not on both survivors after 20 s")
    t_two = time.time()
    time.sleep(0.3)                                 # let the last log lines arrive

    downs = [e["t"] for e in cluster.events_since(t_kill, "down") if e["peer"] == victim]
    leaders = [e["t"] for e in cluster.events_since(t_kill, "leader") if e["server"] in survivors]
    views = [e for e in cluster.events_since(t_kill, "view") if victim not in e["members"]]
    view_ids = {e["view_id"] for e in views}
    repairs = [e for e in cluster.events_since(t_kill, "repair") if e["view_id"] in view_ids]
    row = {
        "kind": kind, "rep": rep, "victim": victim, "keys_moved": len(affected),
        "detection": round(min(downs) - t_kill, 3) if downs else "",
        "election": round(min(leaders) - t_kill, 3) if leaders else "",
        "view": round(min(e["t"] for e in views) - t_kill, 3) if views else "",
        "repaired": round(max(e["t"] for e in repairs) - t_kill, 3) if repairs else "",
        "two_copies": round(t_two - t_kill, 3),
        "repl_sent": sum(e["sent"] for e in repairs),
    }

    # back to three servers: restart, wait until the victim serves its own keys again
    cluster.servers[victim].start()
    own = [k for k in cluster.keys if node_id(HOST, victim) in full(k)]
    if not wait_until(lambda: len(cluster.readable_on(own, [victim])) == len(own), 20, 0.1):
        raise SystemExit(f"repetition {rep}: {victim} did not get its keys back after the restart")
    if not wait_until(lambda: cluster.leader() is not None, 10, 0.1):
        raise SystemExit(f"repetition {rep}: no single leader after the restart")
    return row


def measure_times(base_port, reps, n_keys):
    cluster = Cluster([base_port + i for i in range(3)])
    rows = []
    try:
        cluster.start()
        if not wait_until(lambda: cluster.leader() is not None, 15, 0.1):
            raise SystemExit("no leader after start")
        refused = cluster.write(n_keys)
        if refused:
            raise SystemExit(f"{refused} SETs refused while writing {n_keys} keys")
        for kind in ("follower", "leader"):
            for rep in range(1, reps + 1):
                leader = cluster.leader()
                if kind == "leader":
                    victim = leader
                else:                                   # rotate over the two followers
                    followers = [p for p in cluster.ports if p != leader]
                    victim = followers[rep % 2]
                row = measure_repetition(cluster, victim, kind, rep)
                rows.append(row)
                parts = [f"{name} {row[name]:.2f}" for name in ("detection", "election", "view", "two_copies")
                         if row[name] != ""]
                print(f"  {kind:8s} {rep:2d}: killed {victim}, " + ", ".join(parts) + " s")
    finally:
        cluster.stop()
    return rows


def measure_capacity(base_port, n_keys):
    cluster = Cluster([base_port + 10 + i for i in range(3)])
    try:
        cluster.start()
        if not wait_until(lambda: cluster.leader() is not None, 15, 0.1):
            raise SystemExit("no leader after start")
        refused = cluster.write(n_keys)
        leader = cluster.leader()
        victim = next(p for p in cluster.ports if p != leader)
        survivors = [p for p in cluster.ports if p != victim]
        t_kill = time.time()
        cluster.servers[victim].kill()
        wait_until(lambda: cluster.events_since(t_kill, "repair") and len(
            {e["server"] for e in cluster.events_since(t_kill, "repair")}) >= 2, 20, 0.1)
        time.sleep(1.0)                                 # retries of the refused REPLs
        repairs = cluster.events_since(t_kill, "repair")
        stats = {p: ask(p, "STATS") for p in survivors}
        both = cluster.readable_on(list(cluster.keys), survivors)
        return {"keys": len(cluster.keys), "refused_writes": refused, "victim": victim,
                "stats": stats, "two_copies": len(both), "single_copy": len(cluster.keys) - len(both),
                "repl_full": sum(e["full"] for e in repairs), "repl_sent": sum(e["sent"] for e in repairs)}
    finally:
        cluster.stop()


def summary(rows, field):
    values = [r[field] for r in rows if r[field] != ""]
    if not values:
        return "-"
    return f"median {statistics.median(values):.2f} s, min {min(values):.2f}, max {max(values):.2f} ({len(values)})"


def main():
    parser = argparse.ArgumentParser(description="Level 5: self-repair time and capacity limit")
    parser.add_argument("--reps", type=int, default=10, help="repetitions per victim kind (default 10)")
    parser.add_argument("--keys", type=int, default=200, help="keys for the time measurement")
    parser.add_argument("--full-keys", type=int, default=300, help="keys for the capacity part, 0 = skip")
    parser.add_argument("--base-port", type=int, default=5400)
    parser.add_argument("--csv", default=None, help="write the repetitions to this file")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    random.seed(args.seed)

    print(f"Repair time: {args.keys} keys, {args.reps} x follower, {args.reps} x leader")
    rows = measure_times(args.base_port, args.reps, args.keys)
    for kind in ("follower", "leader"):
        part = [r for r in rows if r["kind"] == kind]
        print(f"\n  {kind} killed:")
        for field in ("detection", "election", "view", "repaired", "two_copies"):
            if kind == "follower" and field == "election":
                continue
            print(f"    {field:11s} {summary(part, field)}")
    print("\n  expected: follower -> two copies ~1.5-2.5 s; leader -> new leader ~1.5-3 s, "
          "two copies ~3-5 s")
    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        print(f"  written: {args.csv}")

    if args.full_keys > 0:
        print(f"\nCapacity: {args.full_keys} keys, one follower killed")
        r = measure_capacity(args.base_port, args.full_keys)
        print(f"  written: {r['keys']} keys ({r['refused_writes']} SETs refused)")
        print(f"  survivors: {r['stats']}  (limit 256 each)")
        print(f"  on both survivors: {r['two_copies']}, on one copy only: {r['single_copy']}")
        print(f"  repair REPLs: {r['repl_sent']} applied, {r['repl_full']} refused with ERR FULL")


if __name__ == "__main__":
    main()
