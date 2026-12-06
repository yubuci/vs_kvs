"""
Latency measurement: the effect of replication on the SET time (Level 2, report section 5).

Three layouts are measured; a new cluster is started for each:
    1 copy    a single server without a role (Level 1 behaviour, no replication)
    2 copies  primary + 1 backup
    3 copies  primary + 2 backups

A single client sends SETs ONE AFTER ANOTHER over a single connection and measures the round-trip
time of each. Since replication is synchronous, the primary returns OK only after the backups have
answered the REPL; the difference shows up directly in this time.

Run (from the repository root):
    python -m tests.measure_latency
    python -m tests.measure_latency --n 2000 --value-size 4080 --repeat 3
    python -m tests.measure_latency --csv result.csv

The results depend on the machine and the operating system; when writing the report, also state
the system the measurement was made on (printed at the start of the output).

Level 4 mode (--level 4, plan section 6, stage C):
    python -m tests.measure_latency --level 4
    python -m tests.measure_latency --level 4 --n 500 --down-n 20 --csv level4.csv

In a sharding cluster with three servers, the SET and GET latency is measured for replicas = 1
(Level 3) and replicas = 2 (Level 4). With replicas = 2, one server is also stopped and the GET time
of keys whose OWNER is down is measured: this is the cost of failover (the client tries the owner
first and goes to the backup when it cannot connect). Windows makes a refused connection wait about
2 s (measured in Level 2); so --down-n is kept small and this row must be interpreted separately in
the table (plan section 11).
"""

import argparse
import csv
import json
import os
import platform
import socket
import statistics
import sys
import tempfile
import time

from client.client import KVClient, ShardedClient
from common.protocol import MAX_KEYS, RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import start_cluster, stop_cluster

HOST = "127.0.0.1"
KEY_POOL = 200      # the keys cycle through this pool (below the 256 limit); later ones are updates


def free_ports(n):
    """Gets n free ports from the operating system (so as not to clash with a running cluster)."""
    socks, ports = [], []
    for _ in range(n):
        s = socket.socket()
        s.bind((HOST, 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports


def build_servers(copies):
    """copies=1: a single server without a role; copies>=2: 1 primary + (copies-1) backups."""
    ports = free_ports(copies)
    if copies == 1:
        return [{"host": HOST, "port": ports[0]}], False
    servers = [{"host": HOST, "port": ports[0], "role": "primary"}]
    servers += [{"host": HOST, "port": p, "role": "backup"} for p in ports[1:]]
    return servers, True


def measure(port, n, warmup, value):
    """Sends warmup + n SETs over the same connection; returns the list of the n measured times (ms).

    The warmup SETs are not measured: the first requests are slow because of connection set-up,
    Python's first calls and the lazy opening of the backup connections.
    """
    times = []
    with KVClient(HOST, port, timeout=10) as c:
        for i in range(warmup + n):
            line = f"SET k{i % KEY_POOL:03d} {value}"
            t0 = time.perf_counter()
            response = c.send_command(line)
            dt = (time.perf_counter() - t0) * 1000.0
            if response != RESP_OK:
                raise RuntimeError(f"unexpected answer: {response!r}")
            if i >= warmup:
                times.append(dt)
    return times


def summarize(times):
    """Mean, median, p95, min and max (ms)."""
    s = sorted(times)
    p95 = s[min(len(s) - 1, int(round(0.95 * len(s))) - 1)]
    return {
        "mean": statistics.fmean(s),
        "median": statistics.median(s),
        "p95": p95,
        "min": s[0],
        "max": s[-1],
    }


# ---------------------------------------------------------------------------
# Level 4 mode: replicas 1 and 2 in a sharding cluster, and GET while the owner is down
# ---------------------------------------------------------------------------

LEVEL4_SERVERS = 3


def write_level4_config(path, servers, replicas):
    """Writes a temporary sharding file. The servers read the replicas value from this file (plan 3.6)."""
    data = {"placement": "ring", "vnodes": 50, "replicas": replicas,
            "servers": [{"host": s["host"], "port": s["port"]} for s in servers]}
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def timed(client, line, expected):
    """Round-trip time (ms) of a single command. Error on an unexpected answer: do not silently record a wrong measurement."""
    t0 = time.perf_counter()
    response = client.send_command(line)
    dt = (time.perf_counter() - t0) * 1000.0
    if response != expected:
        raise RuntimeError(f"{line[:30]!r}: unexpected answer {response!r} (expected {expected!r})")
    return dt


def measure_level4_cluster(replicas, args, value):
    """Starts a cluster; returns the time lists (ms) {"set": [...], "get": [...], "get_owner_down": [...]}.

    SET and GET are measured with the same ShardedClient while the owners are UP (the normal case).
    With replicas >= 2, the first server is then stopped and GET is measured only for keys owned by
    that server.
    """
    servers = [{"host": HOST, "port": p} for p in free_ports(LEVEL4_SERVERS)]
    keys = [f"k{i:03d}" for i in range(KEY_POOL)]
    result = {"set": [], "get": [], "get_owner_down": []}
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "servers_level4.json")
        write_level4_config(path, servers, replicas)
        running = start_cluster(servers, replication=False, quiet=True, cluster_file=path)
        try:
            with ShardedClient(servers, replicas=replicas, timeout=10) as c:
                for i in range(args.warmup + args.n):             # the warmup SETs are not measured (see measure)
                    dt = timed(c, f"SET {keys[i % KEY_POOL]} {value}", RESP_OK)
                    if i >= args.warmup:
                        result["set"].append(dt)
                for i in range(args.warmup + args.n):
                    dt = timed(c, f"GET {keys[i % KEY_POOL]}", f"VALUE {value}")
                    if i >= args.warmup:
                        result["get"].append(dt)

                if replicas >= 2:
                    victim_server, victim_proc = running[0]
                    victim = node_id(victim_server["host"], victim_server["port"])
                    owners = make_owners("ring", [node_id(s["host"], s["port"]) for s in servers], replicas)
                    victim_keys = [k for k in keys if owners(k)[0] == victim]
                    stop_cluster([(victim_server, victim_proc)])
                    for i in range(args.down_n):
                        result["get_owner_down"].append(timed(c, f"GET {victim_keys[i % len(victim_keys)]}",
                                                              f"VALUE {value}"))
                    # Check that the right copy answered: did the failover really go to the backup?
                    if c.last_server() == victim:
                        raise RuntimeError("the owner is down but it seems to have answered")
        finally:
            stop_cluster(running)
    return result


def run_level4(args, value):
    rows = []
    for replicas in (1, 2):
        for rep in range(1, args.repeat + 1):
            times = measure_level4_cluster(replicas, args, value)
            for op, values in times.items():
                if values:
                    rows.append({"replicas": replicas, "op": op, "repeat": rep, **summarize(values)})
            print(f"  replicas {replicas}, repetition {rep}: SET median {statistics.median(times['set']):.3f} ms, "
                  f"GET medyan {statistics.median(times['get']):.3f} ms", file=sys.stderr)

    labels = {"set": "SET", "get": "GET", "get_owner_down": "GET, owner down (failover)"}
    print("\n| replicas | Operation | Mean (ms) | Median (ms) | p95 (ms) | Min (ms) | Max (ms) |")
    print("|---|---|---|---|---|---|---|")
    for replicas in (1, 2):
        for op in ("set", "get", "get_owner_down"):
            group = [r for r in rows if r["replicas"] == replicas and r["op"] == op]
            if not group:
                continue
            agg = {k: statistics.median(r[k] for r in group) for k in ("mean", "median", "p95", "min", "max")}
            print(f"| {replicas} | {labels[op]} | {agg['mean']:.3f} | {agg['median']:.3f} | {agg['p95']:.3f} | "
                  f"{agg['min']:.3f} | {agg['max']:.3f} |")
    print(f"\nSET (replicas 2) includes the synchronous REPL; GET always reads from one copy (R = 1).")
    print(f"The 'owner down' row has {args.down_n} measurements; on Windows a refused connection takes ~2 s.")

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["replicas", "op", "repeat", "mean", "median", "p95", "min", "max"])
            w.writeheader()
            w.writerows(rows)
        print(f"\nCSV: {args.csv}")


def main():
    parser = argparse.ArgumentParser(description="Measures the SET latency with 1, 2 and 3 copies")
    parser.add_argument("--n", type=int, default=1000, help="number of SETs measured per layout (default 1000)")
    parser.add_argument("--warmup", type=int, default=50, help="warmup SETs that are not measured (default 50)")
    parser.add_argument("--value-size", type=int, default=100, help="value length in characters (default 100)")
    parser.add_argument("--repeat", type=int, default=1, help="how many times every layout is measured (with a new cluster)")
    parser.add_argument("--csv", default=None, help="also write the raw summaries to this CSV file")
    parser.add_argument("--level", type=int, choices=(2, 4), default=2,
                        help="2: primary-backup, 1/2/3 copies (default); 4: sharding, replicas 1 and 2 + failover")
    parser.add_argument("--down-n", type=int, default=20,
                        help="Level 4: number of GETs measured while the owner is down (default 20; ~2 s each on Windows)")
    args = parser.parse_args()
    if KEY_POOL > MAX_KEYS:
        raise SystemExit("KEY_POOL must not exceed 256")
    if args.n < 1 or args.warmup < 0 or args.repeat < 1 or args.down_n < 1:
        parser.error("--n, --repeat and --down-n must be at least 1, --warmup at least 0")
    value = "x" * args.value_size

    print(f"System: {platform.system()} {platform.release()}, Python {platform.python_version()}, "
          f"{platform.machine()}")
    if args.level == 4:
        print(f"Level 4: {LEVEL4_SERVERS} servers, {args.n} measurements per operation (+{args.warmup} warmup), "
              f"value {args.value_size} characters, {args.repeat} repetitions\n")
        run_level4(args, value)
        return
    print(f"{args.n} SETs per layout (+{args.warmup} warmup), value {args.value_size} characters, "
          f"{args.repeat} repetitions\n")

    rows = []
    for copies in (1, 2, 3):
        for rep in range(1, args.repeat + 1):
            servers, replication = build_servers(copies)
            running = start_cluster(servers, replication=replication, quiet=True)
            try:
                times = measure(servers[0]["port"], args.n, args.warmup, value)
            finally:
                stop_cluster(running)
            stats = summarize(times)
            rows.append({"copies": copies, "repeat": rep, **stats})
            print(f"  {copies} copies, repetition {rep}: mean {stats['mean']:.3f} ms, "
                  f"medyan {stats['median']:.3f} ms", file=sys.stderr)

    # With repetitions, the median of the medians is taken per layout (so that one slow run does not spoil the result)
    print("\n| Copies | Mean (ms) | Median (ms) | p95 (ms) | Min (ms) | Max (ms) | Median / 1 copy |")
    print("|---|---|---|---|---|---|---|")
    base = None
    for copies in (1, 2, 3):
        group = [r for r in rows if r["copies"] == copies]
        agg = {k: statistics.median(r[k] for r in group) for k in ("mean", "median", "p95", "min", "max")}
        if base is None:
            base = agg["median"]
        print(f"| {copies} | {agg['mean']:.3f} | {agg['median']:.3f} | {agg['p95']:.3f} | "
              f"{agg['min']:.3f} | {agg['max']:.3f} | {agg['median'] / base:.2f}× |")

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["copies", "repeat", "mean", "median", "p95", "min", "max"])
            w.writeheader()
            w.writerows(rows)
        print(f"\nCSV: {args.csv}")


if __name__ == "__main__":
    main()
