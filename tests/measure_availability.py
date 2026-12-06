"""
Availability measurement (Level 4): how many keys become unreadable when servers go down?

In Level 3 every key is on one server (replicas = 1): when a server goes down, all of its keys
are unreadable (~1/3). In Level 4 every key is on two servers (replicas = 2): with one server
down, 0 keys should be unreadable; with two servers down at once, the keys whose two owners are
both down are unreadable (~1/3 with 3 servers).

Two parts:
  - PREDICTION (no servers): the owners of every key are computed with make_owners. A key is
    unreadable if all its owners are down. Ratios with 10,000 keys; all layouts (modN, vnode
    1/10/50/200), replicas 1 and 2, every single server and every pair of servers down.
  - MEASUREMENT (real cluster): for every scenario a FRESH 3-server cluster is started, 250 keys
    are written, the servers of the scenario are stopped (stop_server, simulated crash), then
    every key is read from its surviving owners. For the same 250 keys the result must be
    EXACTLY the predicted number of unreadable keys.

Reads go directly to the surviving owners (instead of the ShardedClient failover): the result
is the same, but Windows makes a connection to a closed port wait ~2 s; going to the dead owner
first for every key would make the measurement take minutes. The client's failover is tested
in test_replicated_cluster and test_client_routing.

The ports are fixed (default 5000-5002): the distribution depends on the ports (see notlar.md, 2026-11-21).

Run (from the repository root):
    python -m tests.measure_availability --offline     # prediction only (seconds)
    python -m tests.measure_availability               # prediction + measurement (modN and vnode 50; ~1 min)
    python -m tests.measure_availability --vnodes 1 10 50 200 --csv availability.csv
"""

import argparse
import csv
import itertools
import os
import tempfile

from client.client import KVClient
from common.protocol import RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import (
    ClusterError, start_cluster, stop_cluster, stop_server, wait_synced, write_shard_config,
)

HOST = "127.0.0.1"
N_SERVERS = 3
OFFLINE_KEYS = 10_000
LIVE_KEYS = 250          # with replicas = 2, ~167 records per server: below 256, no ERR FULL
TIMEOUT = 2.0


def nodes_for(base_port):
    return [node_id(HOST, base_port + i) for i in range(N_SERVERS)]


def scenarios(nodes):
    """Sets of servers to stop: first every single server, then every pair."""
    return [frozenset(c) for r in (1, 2) for c in itertools.combinations(nodes, r)]


def lost_keys(owners, keys, down):
    """Keys whose owners are all in down (unreadable)."""
    return [k for k in keys if set(owners(k)) <= down]


def configs(vnode_list):
    """List of (label, mode, vnodes); vnodes is not used for modN."""
    return [("modN", "modn", 1)] + [(f"vnode {v}", "ring", v) for v in vnode_list]


# ---------------------------------------------------------------------------
# Prediction (no servers)
# ---------------------------------------------------------------------------

def predict_table(base_port, vnode_list, replicas_list):
    """For every layout and replicas: unreadable ratio with 1 and 2 servers down (mean, worst)."""
    nodes = nodes_for(base_port)
    keys = [f"k{i}" for i in range(OFFLINE_KEYS)]
    rows = []
    for label, mode, vnodes in configs(vnode_list):
        for replicas in replicas_list:
            owners = make_owners(mode, nodes, replicas, vnodes)
            row = {"layout": label, "replicas": replicas}
            for n_down in (1, 2):
                fractions = [len(lost_keys(owners, keys, down)) / len(keys)
                             for down in scenarios(nodes) if len(down) == n_down]
                row[f"down{n_down}_mean"] = sum(fractions) / len(fractions)
                row[f"down{n_down}_max"] = max(fractions)
            rows.append(row)
    return rows


def print_predict_table(rows):
    print(f"\nPrediction ({OFFLINE_KEYS} keys): ratio of unreadable keys")
    print("| Layout | replicas | 1 server down (mean / worst) | 2 servers down (mean / worst) |")
    print("|---|---|---|---|")
    for r in rows:
        print(f"| {r['layout']} | {r['replicas']} "
              f"| {pct(r['down1_mean'])} / {pct(r['down1_max'])} "
              f"| {pct(r['down2_mean'])} / {pct(r['down2_max'])} |")


def pct(x):
    return f"{x * 100:.1f} %".replace(".", ",")        # the report is in German: decimal comma


# ---------------------------------------------------------------------------
# Measurement (real cluster)
# ---------------------------------------------------------------------------

def ask(port, line):
    with KVClient(HOST, port, timeout=TIMEOUT) as c:
        return c.send_command(line)


def measure_one(base_port, mode, vnodes, replicas, down, keys, tmp):
    """Start a fresh cluster, write the keys, stop down, count the unreadable keys."""
    nodes = nodes_for(base_port)
    owners = make_owners(mode, nodes, replicas, vnodes)
    port = {n: int(n.rsplit(":", 1)[1]) for n in nodes}
    servers = [{"host": HOST, "port": port[n]} for n in nodes]
    path = os.path.join(tmp, "cluster.json")
    write_shard_config(path, servers, placement=mode, vnodes=vnodes, replicas=replicas)
    running = start_cluster(servers, cluster_file=path, quiet=True)
    try:
        for n in nodes:
            if not wait_synced(HOST, port[n]):
                raise ClusterError(f"{n} did not finish its start-up recovery")
        for k in keys:
            answer = ask(port[owners(k)[0]], f"SET {k} v_{k}")
            if answer != RESP_OK:
                raise ClusterError(f"SET {k}: {answer}")
        for n in down:
            stop_server(running, port[n])
        lost = []
        for k in keys:
            alive = [port[n] for n in owners(k) if n not in down]
            if not any(ask(p, f"GET {k}") == f"VALUE v_{k}" for p in alive):
                lost.append(k)
        return lost
    finally:
        stop_cluster(running)


def measure_table(base_port, vnode_list, replicas_list):
    nodes = nodes_for(base_port)
    keys = [f"k{i}" for i in range(LIVE_KEYS)]
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        for label, mode, vnodes in configs(vnode_list):
            for replicas in replicas_list:
                owners = make_owners(mode, nodes, replicas, vnodes)
                for down in scenarios(nodes):
                    predicted = lost_keys(owners, keys, down)
                    measured = measure_one(base_port, mode, vnodes, replicas, down, keys, tmp)
                    rows.append({
                        "layout": label, "replicas": replicas,
                        "down": "+".join(n.rsplit(":", 1)[1] for n in sorted(down)),
                        "predicted": len(predicted), "measured": len(measured),
                        "same": predicted == measured,
                    })
                    r = rows[-1]
                    print(f"  {label:<9} replicas={replicas} down={r['down']:<10} "
                          f"predicted {r['predicted']:>3}  measured {r['measured']:>3}  {'✓' if r['same'] else '✗ DIFFERENT'}",
                          flush=True)
    return rows


def print_measure_table(rows):
    print(f"\nMeasurement ({LIVE_KEYS} keys, 3 real servers): number of unreadable keys")
    print("| Layout | replicas | Down | Predicted | Measured |")
    print("|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['layout']} | {r['replicas']} | {r['down']} | {r['predicted']} | {r['measured']} |")
    same = sum(r["same"] for r in rows)
    print(f"\nPrediction = measurement (same keys): {same}/{len(rows)}")


def write_csv(path, predict_rows, measure_rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["kind", "layout", "replicas", "down", "predicted", "measured", "ratio_mean", "ratio_max"])
        for r in predict_rows:
            for n_down in (1, 2):
                w.writerow(["predicted", r["layout"], r["replicas"], f"{n_down} servers", "", "",
                            f"{r[f'down{n_down}_mean']:.4f}", f"{r[f'down{n_down}_max']:.4f}"])
        for r in measure_rows:
            w.writerow(["measured", r["layout"], r["replicas"], r["down"], r["predicted"], r["measured"], "", ""])


def main():
    parser = argparse.ArgumentParser(description="Level 4 availability measurement")
    parser.add_argument("--vnodes", type=int, nargs="+", default=None,
                        help="numbers of virtual nodes (default: 1 10 50 200 for the prediction, 50 for the measurement)")
    parser.add_argument("--replicas", type=int, nargs="+", default=[1, 2])
    parser.add_argument("--base-port", type=int, default=5000, help="first port (default 5000)")
    parser.add_argument("--offline", action="store_true", help="prediction only; do not start servers")
    parser.add_argument("--csv", default=None)
    args = parser.parse_args()
    if any(r < 1 or r > N_SERVERS for r in args.replicas):
        parser.error(f"--replicas must be between 1 and {N_SERVERS}")

    predict_rows = predict_table(args.base_port, args.vnodes or [1, 10, 50, 200], args.replicas)
    print_predict_table(predict_rows)

    measure_rows = []
    if not args.offline:
        print(f"\nMeasurement: a fresh cluster for every scenario, ports {args.base_port}-{args.base_port + N_SERVERS - 1}")
        try:
            measure_rows = measure_table(args.base_port, args.vnodes or [50], args.replicas)
        except ClusterError as e:
            print(f"Error: {e}")
            raise SystemExit(1)
        print_measure_table(measure_rows)

    if args.csv:
        write_csv(args.csv, predict_rows, measure_rows)
        print(f"\nCSV: {args.csv}")


if __name__ == "__main__":
    main()
