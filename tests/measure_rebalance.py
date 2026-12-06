"""
Measurement of moved keys and distribution (Level 3, the main measurement of the report).

NO server is NEEDED: the placement is a deterministic computation, so only common/ring.py is
used. That is why the results do not depend on the platform (Windows and Linux give the same numbers).

What is measured:
  1) Ratio of moved keys: when the number of servers changes from N to M (default 3 -> 4 and
     4 -> 3), for what percentage of the keys does the owner change?
     Also: how many of the moved keys moved BETWEEN OLD servers? With consistent hashing this
     number must be 0 (keys only go to the new server / only come from the removed server).
     With mod N it is large.
  2) Distribution: how many keys each of the N servers gets; max / min, ratio to the ideal
     share, standard deviation.

Layouts: mod N and ring (1, 10, 50, 200 virtual nodes).

The server identities affect the ring result (the virtual points are placed by the hash of names
like "127.0.0.1:5000#i"). So the ports are fixed; with --port-sets the measurement is repeated on
different port sets and the min-max range is shown.

Run (from the repository root; takes a few seconds):
    python -m tests.measure_rebalance
    python -m tests.measure_rebalance --port-sets 5
    python -m tests.measure_rebalance --keys 20000 --vnodes 1 10 50 200 500 --csv rebalance.csv
"""

import argparse
import csv
import statistics

from common.ring import make_placement, node_id

HOST = "127.0.0.1"


def make_keys(n):
    """n deterministic keys; the longest has 9 characters (below the limit of 16)."""
    return [f"key{i:06d}" for i in range(n)]


def make_nodes(count, base_port):
    return [node_id(HOST, base_port + i) for i in range(count)]


def owners(mode, nodes, vnodes, keys):
    place = make_placement(mode, nodes, vnodes)
    return [place(k) for k in keys]


def movement(mode, vnodes, keys, nodes_before, nodes_after):
    """Keys that move between two clusters.

    Returns: (ratio of moved keys, number of moved keys that moved between old servers)
    "Between old servers": both the previous and the next owner of the key exist in both clusters.
    """
    before = owners(mode, nodes_before, vnodes, keys)
    after = owners(mode, nodes_after, vnodes, keys)
    common_nodes = set(nodes_before) & set(nodes_after)
    moved = 0
    between_old = 0
    for b, a in zip(before, after):
        if b != a:
            moved += 1
            if b in common_nodes and a in common_nodes:
                between_old += 1
    return moved / len(keys), between_old


def distribution(mode, vnodes, keys, nodes):
    """Keys per server and summaries."""
    counts = {n: 0 for n in nodes}
    for o in owners(mode, nodes, vnodes, keys):
        counts[o] += 1
    values = [counts[n] for n in nodes]
    ideal = len(keys) / len(nodes)
    return {
        "counts": values,
        "min": min(values),
        "max": max(values),
        "max_ideal": max(values) / ideal,          # 1.00 = perfectly balanced
        "stdev_pct": statistics.pstdev(values) / ideal * 100,
    }


def configs(vnode_list):
    """[(label, mode, vnodes), ...]; vnodes is not used for mod N."""
    return [("mod N", "modn", 1)] + [(f"ring, vnode {v}", "ring", v) for v in vnode_list]


def theoretical_move(mode, n_from, n_to):
    """Expected ratio of moved keys (in the ideal case)."""
    if mode == "ring":
        # Only the share of the added server comes / the share of the removed server goes
        return abs(n_to - n_from) / max(n_from, n_to)
    # mod N: a key stays where it is if hash % n_from == hash % n_to.
    # Of lcm(n_from, n_to) consecutive remainders, the two are equal for only min(n_from, n_to).
    from math import lcm
    return 1 - min(n_from, n_to) / lcm(n_from, n_to)


def fmt_range(values, pct=True, digits=1):
    """A single value or a "min - max" range."""
    f = (lambda x: f"{x * 100:.{digits}f} %") if pct else (lambda x: f"{x:.{digits}f}")
    lo, hi = min(values), max(values)
    return f(lo) if abs(hi - lo) < 1e-12 else f"{f(lo)} – {f(hi)}"


def main():
    parser = argparse.ArgumentParser(description="Measurement of moved keys and distribution (no servers needed)")
    parser.add_argument("--keys", type=int, default=10000, help="number of keys (default 10000)")
    parser.add_argument("--vnodes", type=int, nargs="+", default=[1, 10, 50, 200],
                        help="numbers of virtual nodes for the ring (default 1 10 50 200)")
    parser.add_argument("--base-port", type=int, default=5000, help="first port (default 5000)")
    parser.add_argument("--port-sets", type=int, default=1,
                        help="how many different port sets to repeat with (base-port, +100, +200, ...)")
    parser.add_argument("--small", type=int, default=3, help="small cluster (default 3)")
    parser.add_argument("--large", type=int, default=4, help="large cluster (default 4)")
    parser.add_argument("--csv", default=None, help="also write the raw results as CSV")
    args = parser.parse_args()

    keys = make_keys(args.keys)
    bases = [args.base_port + 100 * i for i in range(args.port_sets)]
    small, large = args.small, args.large
    rows = []

    for label, mode, v in configs(args.vnodes):
        for base in bases:
            n_small = make_nodes(small, base)
            n_large = make_nodes(large, base)          # the same servers + the new one(s)
            up, up_between = movement(mode, v, keys, n_small, n_large)
            down, down_between = movement(mode, v, keys, n_large, n_small)
            dist = distribution(mode, v, keys, n_small)
            rows.append({"label": label, "mode": mode, "vnodes": v if mode == "ring" else "",
                         "base_port": base, "up": up, "up_between": up_between,
                         "down": down, "down_between": down_between, **dist})

    print(f"{args.keys} keys, servers {HOST}:{bases[0]}..."
          + (f", {len(bases)} port sets (showing the range)" if len(bases) > 1 else ""))

    # --- Table 1: moved keys ----------------------------------------------------------------
    print(f"\n### Ratio of moved keys ({small} -> {large} and {large} -> {small} servers)\n")
    print(f"| Layout | Expected | {small} -> {large} | Between old servers | "
          f"{large} -> {small} | Between old servers |")
    print("|---|---|---|---|---|---|")
    for label, mode, v in configs(args.vnodes):
        g = [r for r in rows if r["label"] == label]
        exp = theoretical_move(mode, small, large)
        print(f"| {label} | ~{exp * 100:.0f} % | {fmt_range([r['up'] for r in g])} | "
              f"{fmt_range([r['up_between'] for r in g], pct=False, digits=0)} | "
              f"{fmt_range([r['down'] for r in g])} | "
              f"{fmt_range([r['down_between'] for r in g], pct=False, digits=0)} |")

    # --- Table 2: distribution ---------------------------------------------------------------
    ideal = args.keys / small
    print(f"\n### Distribution ({small} servers, ideal share {ideal:.0f} keys)\n")
    print("| Layout | Keys per server | Max / ideal | Std. deviation (% of ideal) |")
    print("|---|---|---|---|")
    for label, _mode, _v in configs(args.vnodes):
        g = [r for r in rows if r["label"] == label]
        if len(g) == 1:
            per_server = " / ".join(str(c) for c in g[0]["counts"])
        else:
            per_server = f"min {min(r['min'] for r in g)}, max {max(r['max'] for r in g)}"
        print(f"| {label} | {per_server} | {fmt_range([r['max_ideal'] for r in g], pct=False, digits=2)} | "
              f"{fmt_range([r['stdev_pct'] for r in g], pct=False, digits=1)} |")

    if args.csv:
        fields = ["label", "mode", "vnodes", "base_port", "up", "up_between", "down", "down_between",
                  "min", "max", "max_ideal", "stdev_pct", "counts"]
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            for r in rows:
                w.writerow({**{k: r[k] for k in fields if k != "counts"},
                            "counts": " ".join(map(str, r["counts"]))})
        print(f"\nCSV: {args.csv}")


if __name__ == "__main__":
    main()
