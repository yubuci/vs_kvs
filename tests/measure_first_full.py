"""
"First ERR FULL" measurement (Level 3 and 4): in theory 3 servers hold 3 x 256 = 768 records, how many in practice?

Since the keys are not spread evenly over the servers, one server reaches 256 before the others;
the next NEW key that lands on that server gets ERR FULL, even if the other servers have room.
This script measures two things:
  - at which key the first ERR FULL comes
  - how many of the first 600 keys get ERR FULL (does the 600-key demo fit?)

Level 4 (--replicas 2): every key is stored on two servers, theoretical limit 3 x 256 / 2 = 384.
If ONE of a key's TWO owners is full, the key gets ERR FULL (the server takes the write back, see
the Level 4 plan 3.1); every accepted key is written to both owners. The demo size changes too:
the Level 3 demo uses 600 keys, the Level 4 demo 250 keys (600 do not fit).

For every layout and every key set, two numbers are put side by side:
  - PREDICTION: computed in advance with ring.py, since the placement is deterministic (no servers)
  - MEASUREMENT: the keys are written one by one to 3 real servers (separate processes, --cluster)
Both must be EXACTLY the same. If they differ, there is a bug in the server's 256 limit or in the placement.

The measurement does not use ShardedClient: the (first) owner of the key is computed with make_owners
and that server is contacted directly with KVClient (the same rule; a server rejects keys it does not
own with WRONG_NODE).

The ports are fixed: the virtual points are placed by the hash of the server name ("127.0.0.1:5000#i"),
so the distribution depends on the ports (see notlar.md, 2026-11-21). --port-sets tries different port sets.

Run (from the repository root):
    python -m tests.measure_first_full                 # prediction + measurement (a few minutes)
    python -m tests.measure_first_full --offline       # prediction only (seconds)
    python -m tests.measure_first_full --key-sets 10 --port-sets 3 --csv first_full.csv
    python -m tests.measure_first_full --replicas 1 2 --csv first_full.csv   # Level 3 and 4 side by side
"""

import argparse
import csv
import os
import statistics
import tempfile

from client.client import KVClient
from common.protocol import ERR_FULL, MAX_KEYS, RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import ClusterError, start_cluster, stop_cluster, wait_synced, write_shard_config

HOST = "127.0.0.1"
N_SERVERS = 3
DEMO_KEYS = 600                      # Level 3 demosu
DEMO_KEYS_BY_REPLICAS = {1: 600, 2: 250}   # Level 4 demosu 250 key (scripts/demo_level4.py)
# Pigeonhole: at key 3 x 256 + 1 = 769 one server is certainly full
MAX_ATTEMPTS = N_SERVERS * MAX_KEYS + 1


def key_stream(key_set):
    """The keys of one key set; every set has different keys (the longest has 9 characters)."""
    return [f"s{key_set:02d}_{i:04d}" for i in range(MAX_ATTEMPTS)]


def nodes_for(base_port):
    return [node_id(HOST, base_port + i) for i in range(N_SERVERS)]


def predict(place, keys):
    """Level 3 (one copy) prediction. Returns: (position of the first ERR FULL (from 1), number of
    ERR FULL in the first 600, distribution at 600). Used by plot_figures.py; the signature did not change."""
    return predict_owners(lambda key: [place(key)], keys, DEMO_KEYS)


def predict_owners(owners, keys, demo):
    """Prediction without servers, n copies: owners(key) -> [owner, backup, ...].

    If ONE of the owners is full, the key gets ERR FULL and is written nowhere (the server takes it
    back); otherwise it takes one place on every owner. Returns: (position of the first ERR FULL
    (from 1), number of ERR FULL among the first demo keys, records per server at the demo point).
    """
    counts = {}
    first_full = None
    full_in_demo = 0
    at_demo = None
    for i, key in enumerate(keys, start=1):
        holders = owners(key)
        if any(counts.get(h, 0) >= MAX_KEYS for h in holders):   # an owner is full: ERR FULL
            if first_full is None:
                first_full = i
            if i <= demo:
                full_in_demo += 1
        else:
            for h in holders:
                counts[h] = counts.get(h, 0) + 1
        if i == demo:
            at_demo = dict(counts)
        if first_full is not None and i >= demo:
            break
    return first_full, full_in_demo, at_demo


def measure(place, keys, base_port, mode, vnodes, replicas=1, demo=DEMO_KEYS):
    """Measurement on the real cluster; returns the same format as predict_owners().

    place(key): the FIRST owner of the key; the SET goes there. With replicas >= 2 the server sends
    REPL to the other owner, and if that one is full it takes the write back and returns ERR FULL.
    """
    servers = [{"host": HOST, "port": base_port + i} for i in range(N_SERVERS)]
    with tempfile.TemporaryDirectory() as tmp:
        cfg = os.path.join(tmp, "cluster.json")
        write_shard_config(cfg, servers, placement=mode, vnodes=vnodes,
                           replicas=replicas if replicas > 1 else None)
        running = start_cluster(servers, quiet=True, cluster_file=cfg)
        clients = {}
        try:
            for s in servers:
                # Level 4: writing before the start-up recovery (ERR SYNCING) is finished would spoil the measurement
                if not wait_synced(HOST, s["port"]):
                    raise ClusterError(f"{s['port']} did not finish its start-up recovery")
                clients[node_id(HOST, s["port"])] = KVClient(HOST, s["port"], timeout=10)
            first_full = None
            full_in_demo = 0
            for i, key in enumerate(keys, start=1):
                response = clients[place(key)].send_command(f"SET {key} v")
                if response == ERR_FULL:
                    if first_full is None:
                        first_full = i
                    if i <= demo:
                        full_in_demo += 1
                elif response != RESP_OK:
                    raise RuntimeError(f"{key}: unexpected answer {response!r}")
                if first_full is not None and i >= demo:
                    break
            # Actual record counts from the servers (for information only)
            stats = {n: c.send_command("STATS") for n, c in clients.items()}
        finally:
            for c in clients.values():
                c.close()
            stop_cluster(running)
    return first_full, full_in_demo, stats


def configs(vnode_list):
    return [("mod N", "modn", 1)] + [(f"ring, vnode {v}", "ring", v) for v in vnode_list]


def main():
    parser = argparse.ArgumentParser(description="First ERR FULL measurement: prediction and real cluster")
    parser.add_argument("--vnodes", type=int, nargs="+", default=[1, 10, 50, 200])
    parser.add_argument("--key-sets", type=int, default=5, help="number of different key sets (default 5)")
    parser.add_argument("--base-port", type=int, default=5000, help="first port (default 5000)")
    parser.add_argument("--port-sets", type=int, default=1, help="number of port sets (base, +100, ...)")
    parser.add_argument("--offline", action="store_true", help="prediction only; do not start servers")
    parser.add_argument("--replicas", type=int, nargs="+", default=[1],
                        help="numbers of copies (1 = Level 3, 2 = Level 4; e.g. --replicas 1 2)")
    parser.add_argument("--csv", default=None)
    args = parser.parse_args()
    if any(r not in DEMO_KEYS_BY_REPLICAS for r in args.replicas):
        parser.error(f"--replicas can only be {sorted(DEMO_KEYS_BY_REPLICAS)}")

    bases = [args.base_port + 100 * i for i in range(args.port_sets)]
    rows = []
    mismatches = 0
    for replicas in args.replicas:
        demo = DEMO_KEYS_BY_REPLICAS[replicas]
        for label, mode, v in configs(args.vnodes):
            for base in bases:
                owners = make_owners(mode, nodes_for(base), replicas, v)
                place = lambda key, owners=owners: owners(key)[0]      # the SET goes to the first owner
                for ks in range(args.key_sets):
                    keys = key_stream(ks)
                    p_first, p_demo, p_dist = predict_owners(owners, keys, demo)
                    row = {"replicas": replicas, "label": label, "mode": mode,
                           "vnodes": v if mode == "ring" else "", "base_port": base, "key_set": ks,
                           "demo_keys": demo, "pred_first_full": p_first, "pred_full_in_demo": p_demo,
                           "dist_at_demo": " / ".join(str(p_dist.get(n, 0)) for n in nodes_for(base))}
                    if not args.offline:
                        try:
                            m_first, m_demo, _stats = measure(place, keys, base, mode, v, replicas, demo)
                        except ClusterError as e:
                            raise SystemExit(f"Error: the cluster could not be started: {e}")
                        row.update(meas_first_full=m_first, meas_full_in_demo=m_demo,
                                   match=(m_first, m_demo) == (p_first, p_demo))
                        if not row["match"]:
                            mismatches += 1
                            print(f"  MISMATCH: replicas {replicas}, {label}, port {base}, key set {ks}: "
                                  f"predicted {p_first}/{p_demo}, measured {m_first}/{m_demo}")
                    rows.append(row)
                print(f"  replicas {replicas}, {label}, port {base}: done", flush=True)

    src = "predicted" if args.offline else "measurement (compared with the prediction)"
    key_first = "pred_first_full" if args.offline else "meas_first_full"
    key_demo = "pred_full_in_demo" if args.offline else "meas_full_in_demo"
    for replicas in args.replicas:
        demo = DEMO_KEYS_BY_REPLICAS[replicas]
        limit = N_SERVERS * MAX_KEYS // replicas
        print(f"\n### First ERR FULL, {N_SERVERS} servers, replicas {replicas} ({src}; {args.key_sets} key sets"
              + (f", {len(bases)} port sets" if len(bases) > 1 else f", portlar {bases[0]}...") + ")\n")
        head = (f"| Layout | First ERR FULL (median) | Min - max | ERR FULL at {demo} keys (median) "
                f"| {demo} keys fit |")
        sep = "|---|---|---|---|---|"
        if not args.offline:
            head += " Prediction = measurement |"
            sep += "---|"
        print(head)
        print(sep)
        for label, _mode, _v in configs(args.vnodes):
            g = [r for r in rows if r["label"] == label and r["replicas"] == replicas]
            firsts = [r[key_first] for r in g]
            demos = [r[key_demo] for r in g]
            fits = sum(1 for d in demos if d == 0)
            line = (f"| {label} | {statistics.median(firsts):.0f} | {min(firsts)} – {max(firsts)} | "
                    f"{statistics.median(demos):.0f} | {fits}/{len(g)} |")
            if not args.offline:
                line += f" {sum(r['match'] for r in g)}/{len(g)} |"
            print(line)
        print(f"\nTheoretical limit: {N_SERVERS} x {MAX_KEYS} / {replicas} = {limit} keys.")
    if not args.offline:
        print("Prediction and measurement are the same in every run." if mismatches == 0
              else f"CAUTION: prediction and measurement differ in {mismatches} runs.")

    if args.csv:
        fields = list(rows[0].keys())
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows(rows)
        print(f"CSV: {args.csv}")
    if mismatches:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
