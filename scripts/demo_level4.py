"""
Level 4 demo: sharding + replication (N = 2), live, on your own machine.

Run (from the repository root):
    python -m scripts.demo_level4                     # servers_level4.json, 250 keys
    python -m scripts.demo_level4 --verbose           # also list who answered every single key
    python -m scripts.demo_level4 --stop 5001         # stop another server instead of the first one

What it shows, in order (plan 6, stage C):
  1. 250 keys are written; every key is stored on its owner AND its backup, so the servers
     together hold about 500 records (STATS per server).
  2. One server stops: ALL 250 keys are still readable. For every key the demo shows who
     answered: the owner, or the backup when the owner is the stopped server.
     (Level 3 lost about a third of the keys here.)
  3. While it is down, 20 new keys are written. Their other copy holder accepts them.
  4. The server restarts, recovers its data from the others (SYNC), and the 20 new keys are
     read DIRECTLY from it: the restarted server got the writes it missed.

Why 250 keys and not 600 as in Level 3: every key now takes two places. Three servers hold at
most 3 * 256 / 2 = 384 keys in theory, and the first ERR FULL comes at about 366 (plan 7).

The servers are started by scripts/start_cluster.py and are always stopped at the end.
The demo checks its own results and exits with code 1 if an expectation fails, so it doubles
as a quick end-to-end check.
"""

import argparse
import sys
from collections import Counter

from client.client import KVClient, KVError, ShardedClient, format_stats_report
from common.config import ConfigError, load_shard_config
from common.protocol import RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import (
    ClusterError, restart_server, start_cluster, stop_cluster, stop_server, wait_synced,
)

KEY_COUNT = 250
NEW_KEY_COUNT = 20
SYNC_TIMEOUT = 15.0          # seconds; recovery pulls from two servers, each answers within ~1 s locally


def key_name(i):
    return f"key{i}"            # at most 16 characters (protocol limit) for any i < 10**12


def new_key_name(i):
    return f"new{i}"


class Check:
    """Collects the demo's own pass/fail checks, so the end can say clearly what worked."""

    def __init__(self, out):
        self.out = out
        self.failed = []

    def __call__(self, ok, text):
        self.out(f"   [{'OK' if ok else 'FAIL'}] {text}")
        if not ok:
            self.failed.append(text)
        return ok


def run_demo(config, stop_port=None, key_count=KEY_COUNT, verbose=False, out=print):
    """Run the whole scenario. `config` comes from load_shard_config (plus "path"). Returns a summary dict."""
    servers, placement, vnodes, replicas = (config["servers"], config["placement"], config["vnodes"],
                                            config["replicas"])
    if replicas < 2:
        raise ConfigError(f'{config["path"]}: the Level 4 demo needs "replicas" >= 2, the file says {replicas}')
    ids = [node_id(s["host"], s["port"]) for s in servers]
    holders_of = make_owners(placement, ids, replicas, vnodes)      # the same function the client uses
    check = Check(out)

    victim_server = servers[0] if stop_port is None else next((s for s in servers if s["port"] == stop_port), None)
    if victim_server is None:
        raise ConfigError(f"--stop {stop_port}: no such server in {config['path']}")
    victim = node_id(victim_server["host"], victim_server["port"])

    out(f"Placement: {placement}, vnodes={vnodes}, replicas={replicas}")
    out(f"Servers:   {', '.join(ids)}\n")

    running = start_cluster(servers, replication=False, quiet=True, cluster_file=config["path"])
    try:
        with ShardedClient(servers, placement, vnodes, replicas=replicas) as client:

            # --- 1. write ------------------------------------------------------------------------
            out(f"1. Writing {key_count} keys (each one goes to its owner, the owner copies it to the backup)")
            answers = Counter(client.send_command(f"SET {key_name(i)} value-{i}") for i in range(key_count))
            check(answers[RESP_OK] == key_count, f"{answers[RESP_OK]} of {key_count} SETs answered OK "
                                                 f"(other answers: {dict(answers - Counter({RESP_OK: key_count}))})")
            counts = client.stats_per_server()
            out(format_stats_report(counts))
            total = sum(c for c in counts.values() if c is not None)
            check(total == replicas * key_count,
                  f"the servers hold {total} records = {replicas} x {key_count}: every key has {replicas} copies")
            out("")

            # --- 2. one server stops -------------------------------------------------------------
            out(f"2. Stopping {victim} ...")
            stop_server(running, victim_server["port"])
            by_role, unreadable = Counter(), []
            for i in range(key_count):
                key = key_name(i)
                try:
                    ok = client.send_command(f"GET {key}") == f"VALUE value-{i}"
                except KVError:
                    ok = False
                if not ok:
                    unreadable.append(key)
                    continue
                holders = holders_of(key)
                role = "owner" if client.last_server() == holders[0] else "backup"
                by_role[(client.last_server(), role)] += 1
                if verbose:
                    out(f"   {key:>8}: holders {holders[0]}, {holders[1]} -> answered by {client.last_server()} ({role})")
            out("   who answered:")
            for (server, role), n in sorted(by_role.items()):
                out(f"     {server} as {role}: {n} keys")
            victim_owned = sum(1 for i in range(key_count) if holders_of(key_name(i))[0] == victim)
            check(not unreadable, f"{key_count - len(unreadable)} of {key_count} keys readable "
                                  f"(unreadable: {unreadable[:5]}{' ...' if len(unreadable) > 5 else ''})")
            backup_answers = sum(n for (_s, role), n in by_role.items() if role == "backup")
            check(backup_answers == victim_owned,
                  f"the {victim_owned} keys owned by {victim} were answered by their backup ({backup_answers})")
            out("")

            # --- 3. write while it is down -------------------------------------------------------
            # Only keys the stopped server ALSO holds can come back to it; the others never belong there.
            new_keys = []
            i = 0
            while len(new_keys) < NEW_KEY_COUNT:
                if victim in holders_of(new_key_name(i)):
                    new_keys.append(new_key_name(i))
                i += 1
            out(f"3. Writing {NEW_KEY_COUNT} new keys while {victim} is down (all of them have {victim} as a holder)")
            written = 0
            for key in new_keys:
                try:
                    written += client.send_command(f"SET {key} while-down-{key}") == RESP_OK
                except KVError as e:
                    out(f"   {key}: {e}")
            check(written == NEW_KEY_COUNT, f"{written} of {NEW_KEY_COUNT} written; each one now has ONE live copy")
            out("")

            # --- 4. restart and recover ----------------------------------------------------------
            out(f"4. Restarting {victim}; it starts empty and pulls its keys from the others (SYNC) ...")
            restart_server(running, victim_server["port"], quiet=True)
            synced = wait_synced(victim_server["host"], victim_server["port"], SYNC_TIMEOUT)
            check(synced, f"{victim} finished recovering within {SYNC_TIMEOUT:g} s")
            out(f"   GET directly from {victim} (no client routing, no failover):")
            back = 0
            with KVClient(victim_server["host"], victim_server["port"]) as direct:
                for key in new_keys:
                    answer = direct.send_command(f"GET {key}")
                    back += answer == f"VALUE while-down-{key}"
                    if verbose or answer != f"VALUE while-down-{key}":
                        out(f"     {key}: {answer}")
            check(back == NEW_KEY_COUNT, f"{back} of {NEW_KEY_COUNT} keys written while it was down are on {victim} now")
            out(format_stats_report(client.stats_per_server()))
            total_after = sum(c for c in client.stats_per_server().values() if c is not None)
            check(total_after == replicas * (key_count + NEW_KEY_COUNT),
                  f"total {total_after} = {replicas} x {key_count + NEW_KEY_COUNT}: every key has {replicas} copies again")

        out("")
        if check.failed:
            out(f"{len(check.failed)} check(s) failed (see FAIL above).")
        else:
            out("All checks passed: one server down loses no key, and a restarted server catches up.")
        return {"failed": check.failed, "unreadable_while_down": len(unreadable),
                "answered_by_backup": backup_answers, "new_keys_back": back, "synced": synced}
    finally:
        stop_cluster(running)


def main():
    parser = argparse.ArgumentParser(description="Level 4 demo: sharding + replication (N = 2)")
    parser.add_argument("--config", default="servers_level4.json", help="cluster file (default: servers_level4.json)")
    parser.add_argument("--stop", type=int, help="port of the server to stop (default: the first one)")
    parser.add_argument("--keys", type=int, default=KEY_COUNT, help=f"number of keys (default {KEY_COUNT})")
    parser.add_argument("--verbose", action="store_true", help="show who answered every single key")
    args = parser.parse_args()
    if args.keys < 1:
        parser.error("--keys must be at least 1")

    try:
        config = load_shard_config(args.config)
        config["path"] = args.config
        summary = run_demo(config, args.stop, args.keys, args.verbose)
    except (ConfigError, ClusterError, KVError) as e:
        print(f"Error: {e}", file=sys.stderr)
        raise SystemExit(2)
    except KeyboardInterrupt:
        raise SystemExit(130)
    raise SystemExit(1 if summary["failed"] else 0)


if __name__ == "__main__":
    main()
