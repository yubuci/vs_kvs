"""
Level 5 demo: failure detection, leader election and self-repair, live, on your own machine.

Run (from the repository root):
    python -m scripts.demo_level5                    # servers_level5.json, 200 keys, the leader is stopped
    python -m scripts.demo_level5 --stop follower    # stop a server that is NOT the leader instead

What it shows, in order (plan 6, stage B):
  1. Three servers start; they elect a leader (LEADER, protocol 1.4). 200 keys are written:
     every key is on two servers (STATS about 133 / 133 / 133, total 400).
  2. The leader stops (kill: a crash). The other two notice it (heartbeat) and elect a new
     leader with a higher term. The demo prints how long that took.
  3. The new leader announces the view "two servers". Every key whose copy was on the stopped
     server is copied again: after a few seconds EVERY key is on BOTH remaining servers
     (STATS 200 / 200). In Level 4 these keys stayed on one copy until the server came back,
     and a second failure would have lost them.
  4. While the server is down, 10 new keys are written.
  5. The stopped server restarts: it is taken back into the view, pulls its keys (including
     the 10 written while it was down) and answers them itself. All three name the same leader.

Why 200 keys: while one of three servers is down, the other two hold EVERY key, and a server
holds at most 256 (plan 3.1, "capacity"). With more keys the repair stops at 256 (ERR FULL).

The servers are started by scripts/start_cluster.py and are always stopped at the end.
The demo checks its own results and exits with code 1 if an expectation fails.
"""

import argparse
import sys
import time
from collections import Counter

from client.client import (
    KVClient, KVError, ShardedClient, format_leader_report, format_stats_report, summarize_leaders,
)
from common.config import ConfigError, load_shard_config
from common.protocol import RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import (
    ClusterError, restart_server, start_cluster, stop_cluster, stop_server, wait_synced,
)

KEY_COUNT = 200
NEW_KEY_COUNT = 10
LIMIT = 20.0            # s; wait at most this long for the election and the repair (expected 1.5-3 s)
POLL = 0.05             # s; interval of the waiting loops


def key_name(i):
    return f"key{i}"


def new_key_name(i):
    return f"new{i}"


class Check:
    """The demo's own checks (same as demo_level4): at the end it is clearly visible what worked."""

    def __init__(self, out):
        self.out = out
        self.failed = []

    def __call__(self, ok, text):
        self.out(f"   [{'OK' if ok else 'FAIL'}] {text}")
        if not ok:
            self.failed.append(text)
        return ok


def wait_for(predicate, limit=LIMIT):
    """Wait until predicate() is true. Returns: (last value, elapsed time); (None, limit) on timeout."""
    start = time.monotonic()
    while time.monotonic() - start < limit:
        value = predicate()
        if value:
            return value, time.monotonic() - start
        time.sleep(POLL)
    return None, limit


def direct_get(host, port, key):
    """Ask a server DIRECTLY (no redirect, no failover); None if unreachable."""
    try:
        with KVClient(host, port, timeout=2.0) as c:
            return c.send_command(f"GET {key}")
    except KVError:
        return None


def run_demo(config, stop="leader", key_count=KEY_COUNT, out=print):
    servers, placement, vnodes = config["servers"], config["placement"], config["vnodes"]
    if not config.get("self_healing"):
        raise ConfigError(f'{config["path"]}: the Level 5 demo needs "self_healing": true')
    by_id = {node_id(s["host"], s["port"]): s for s in servers}
    by_port = {s["port"]: node_id(s["host"], s["port"]) for s in servers}
    full_owners = make_owners(placement, list(by_id), config["replicas"], vnodes)   # full view (= Level 4)
    check = Check(out)

    out(f"Placement: {placement}, vnodes={vnodes}, replicas={config['replicas']}, self_healing=true")
    out(f"Servers:   {', '.join(by_id)}\n")

    running = start_cluster(servers, replication=False, quiet=True, cluster_file=config["path"])
    try:
        with ShardedClient(servers, placement, vnodes, replicas=config["replicas"]) as client:

            def agreed(alive_ports, newer_than=0):
                """(term, port) if all live servers name the same live leader."""
                leaders = client.leaders()
                values = {leaders[by_port[p]] for p in alive_ports}
                if len(values) == 1:
                    value = values.pop()
                    if value and value[1] in alive_ports and value[0] > newer_than:
                        return value
                return None

            # --- 1. leader and write ---------------------------------------------------------
            out("1. Waiting for the servers to elect a leader ...")
            all_ports = list(by_port)
            leader, took = wait_for(lambda: agreed(all_ports))
            check(leader is not None, f"one leader agreed by all three after {took:.1f} s")
            if leader is None:
                return {"failed": check.failed}
            out(format_leader_report(client.leaders()))
            term, leader_port = leader

            # At start-up every server pulls data from the others (Level 4 recovery) and meanwhile answers
            # SET/GET with ERR SYNCING. On Windows this can take LONGER than the election (connecting to a peer
            # that is not up yet waits for the timeout): even if the leader is ready, wait for everyone before writing.
            synced = all(wait_synced(s["host"], s["port"]) for s in servers)
            check(synced, "all three servers finished their start-up recovery (no ERR SYNCING)")

            out(f"\n   Writing {key_count} keys (each one on two servers) ...")
            answers = Counter(client.send_command(f"SET {key_name(i)} value-{i}") for i in range(key_count))
            check(answers[RESP_OK] == key_count, f"{answers[RESP_OK]} of {key_count} SETs answered OK")
            counts = client.stats_per_server()
            out(format_stats_report(counts))
            check(sum(c or 0 for c in counts.values()) == 2 * key_count,
                  f"the servers hold {2 * key_count} records: every key has two copies")
            out("")

            # --- 2. a server stops: detection and (if it was the leader) election ------------------
            if stop == "leader":
                victim_port = leader_port
            else:
                victim_port = next(p for p in all_ports if p != leader_port)
            victim = by_port[victim_port]
            survivors = [p for p in all_ports if p != victim_port]
            lost_copy = [key_name(i) for i in range(key_count) if victim in full_owners(key_name(i))]
            role = "the LEADER" if victim_port == leader_port else "a follower"
            out(f"2. Stopping {victim} ({role}). {len(lost_copy)} keys had a copy on it.")
            stop_server(running, victim_port)
            t_kill = time.monotonic()
            if victim_port == leader_port:
                new_leader, _ = wait_for(lambda: agreed(survivors, newer_than=term))
                elected = time.monotonic() - t_kill
                check(new_leader is not None and new_leader[1] != victim_port,
                      f"new leader after {elected:.2f} s: {new_leader and by_port[new_leader[1]]}, "
                      f"term {new_leader and new_leader[0]} (was {term})")
                if new_leader:
                    term, leader_port = new_leader
            out(format_leader_report(client.leaders()))
            out("")

            # --- 3. repair: every key on BOTH survivors --------------------------------------------
            out(f"3. Waiting until every key is on BOTH remaining servers ({', '.join(map(str, survivors))}) ...")
            s1, s2 = (by_id[by_port[p]] for p in survivors)

            def missing_copies():
                return [k for k in lost_copy
                        if direct_get(s1["host"], s1["port"], k) != f"VALUE value-{k[3:]}"
                        or direct_get(s2["host"], s2["port"], k) != f"VALUE value-{k[3:]}"]

            done, _ = wait_for(lambda: not missing_copies())
            repaired = time.monotonic() - t_kill
            check(bool(done), f"all {len(lost_copy)} keys that had lost a copy are on both survivors again, "
                              f"{repaired:.2f} s after the failure")
            counts = client.stats_per_server()
            out(format_stats_report(counts))
            check(all(counts[by_port[p]] == key_count for p in survivors),
                  f"each survivor holds all {key_count} keys (two servers, two copies)")
            out("   (Level 4: these keys stayed on ONE copy until the server came back.)\n")

            # --- 4. write while it is down ---------------------------------------------------------
            new_keys, i = [], 0
            while len(new_keys) < NEW_KEY_COUNT:                # in the full view, these keys have a copy on the victim
                if victim in full_owners(new_key_name(i)):
                    new_keys.append(new_key_name(i))
                i += 1
            out(f"4. Writing {NEW_KEY_COUNT} new keys while {victim} is down (in the full view they belong to it)")
            written = sum(client.send_command(f"SET {k} while-down-{k}") == RESP_OK for k in new_keys)
            check(written == NEW_KEY_COUNT, f"{written} of {NEW_KEY_COUNT} written")
            out("")

            # --- 5. restart: back into the view ----------------------------------------------------
            out(f"5. Restarting {victim}; the leader takes it back into the view, it pulls its keys ...")
            restart_server(running, victim_port, quiet=True)
            vs = by_id[victim]

            def back_with_data():
                if not wait_synced(vs["host"], victim_port, timeout=0.5):
                    return False
                old = all(direct_get(vs["host"], victim_port, k) == f"VALUE value-{k[3:]}" for k in lost_copy)
                new = all(direct_get(vs["host"], victim_port, k) == f"VALUE while-down-{k}" for k in new_keys)
                return old and new

            ok, _ = wait_for(back_with_data)
            rejoined = time.monotonic() - t_kill
            check(bool(ok), f"{victim} answers its {len(lost_copy)} old keys and the {NEW_KEY_COUNT} new ones "
                            f"itself (no failover)")
            final, _ = wait_for(lambda: agreed(all_ports, newer_than=0))
            check(final is not None and final[1] == leader_port,
                  f"all three name the same leader: {final and by_port[final[1]]}, term {final and final[0]}")
            out(format_leader_report(client.leaders()))
            counts = client.stats_per_server()
            out(format_stats_report(counts))
            out("   (The total is above 2 x keys: the survivors keep their extra copies; no cleanup, plan 9.)")
            summary = summarize_leaders(client.leaders())

        out("")
        if check.failed:
            out(f"{len(check.failed)} check(s) failed (see FAIL above).")
        else:
            out("All checks passed: a failure is detected, a leader is elected, every key gets its "
                "second copy back, and a restarted server rejoins.")
        return {"failed": check.failed, "repaired_after": repaired, "rejoined_after": rejoined,
                "leader": summary}
    finally:
        stop_cluster(running)


def main():
    parser = argparse.ArgumentParser(description="Level 5 demo: heartbeat, leader election, self-repair")
    parser.add_argument("--config", default="servers_level5.json", help="cluster file (default: servers_level5.json)")
    parser.add_argument("--stop", choices=["leader", "follower"], default="leader",
                        help="which server to stop (default: the leader)")
    parser.add_argument("--keys", type=int, default=KEY_COUNT,
                        help=f"number of keys (default {KEY_COUNT}; above 256 the repair stops at ERR FULL)")
    args = parser.parse_args()
    if not 1 <= args.keys <= 256:
        parser.error("--keys must be between 1 and 256 (two servers must hold every key during the failure)")

    try:
        config = load_shard_config(args.config)
        config["path"] = args.config
        summary = run_demo(config, args.stop, args.keys)
    except (ConfigError, ClusterError, KVError) as e:
        print(f"Error: {e}", file=sys.stderr)
        raise SystemExit(2)
    except KeyboardInterrupt:
        raise SystemExit(130)
    raise SystemExit(1 if summary["failed"] else 0)


if __name__ == "__main__":
    main()
