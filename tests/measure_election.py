"""
Measurement of the leader election time and of election safety (Level 5).

Part 1, prediction (no servers): with the Sim from tests/test_election.py, i.e. the real Election
code with a fake clock and a fake network. The time from the leader's failure until all servers
know the new leader; 200 scenarios with the values from the plan (election timeout 1.5-3 s, LEAD
every 0.5 s).

Part 2, measurement (real cluster): three real servers with "self_healing": true. Every repetition:
  1. Wait until everyone names the same leader (LEADER command, protocol 1.4).
  2. Wait a random moment (0-0.5 s, i.e. a random point in the heartbeat interval) and kill the
     leader (stop_server: kill, simulated crash).
  3. Ask the two survivors LEADER every 20 ms. "New leader" = both name the SAME live server with
     a term higher than the old one. Time = that moment - moment of the kill.
  4. Restart the killed server and wait until it names the new leader too.
All LEADER answers are recorded during the measurement: if two DIFFERENT leaders are seen in the
same term, election safety is broken (expected: never).

Expected (same logic as part 1): a follower becomes a candidate 1.5-3 s after the last LEAD; the
leader died at most 0.5 s after that LEAD, so ~1.0-3.0 s after the kill. The real measurement adds
network delay and the 20 ms polling interval. A "term jump" > 1 means that the first election round
had no result (split vote).

Run (from the repository root):
    python -m tests.measure_election --offline           # prediction only (seconds)
    python -m tests.measure_election                     # prediction + 10 repetitions (~1 min)
    python -m tests.measure_election --reps 20 --csv election.csv
"""

import argparse
import csv
import json
import os
import random
import statistics
import tempfile
import time

from client.client import KVClient, KVError
from common.protocol import parse_leader
from scripts.start_cluster import (
    ClusterError, restart_server, start_cluster, stop_cluster, stop_server, wait_synced,
)

HOST = "127.0.0.1"
POLL = 0.02            # s; LEADER polling interval (resolution of the measurement)
ASK_TIMEOUT = 0.3      # s; wait at most this long for the answer to a single LEADER question
LEADER_LIMIT = 15.0    # s; if there is no new leader within this time, the repetition counts as failed
SIM_RUNS = 200


# ---------------------------------------------------------------------------
# Part 1: prediction (real Election code, fake clock and network)
# ---------------------------------------------------------------------------

def predict(runs=SIM_RUNS, seed=1000):
    """Times (s) from the leader's failure to the new leader, with Sim. Returns: a list."""
    from tests.test_election import HB, Sim     # only needed for the prediction (unittest module)
    times = []
    for i in range(runs):
        sim = Sim(seed=seed + i)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        sim.run(HB * random.Random(seed + i).uniform(1.0, 2.0))   # let the leader send at least one LEAD
        sim.down.add(sim.one_leader())
        times.append(sim.run_until(lambda: sim.one_leader() is not None, 10))
    return [t for t in times if t is not None]


# ---------------------------------------------------------------------------
# Part 2: real cluster
# ---------------------------------------------------------------------------

def ask_leader(port):
    """(term, leader_port | None), or None if unreachable / the answer is broken."""
    try:
        with KVClient(HOST, port, timeout=ASK_TIMEOUT) as c:
            return parse_leader(c.send_command("LEADER"))
    except KVError:
        return None


class Observer:
    """Records all LEADER answers: term -> leader ports named in that term."""

    def __init__(self):
        self.by_term = {}
        self.answers = 0

    def poll(self, ports):
        """Ask the ports, record the answers and return them ({port: answer})."""
        result = {}
        for p in ports:
            answer = ask_leader(p)
            result[p] = answer
            if answer is not None:
                self.answers += 1
                term, leader = answer
                if leader is not None:
                    self.by_term.setdefault(term, set()).add(leader)
        return result

    def violations(self):
        """Terms in which more than one leader was seen (expected: empty)."""
        return {term: leaders for term, leaders in self.by_term.items() if len(leaders) > 1}


def agreed(answers, alive, newer_than=0):
    """(term, port) if all live servers name the same live leader with the same term greater than newer_than."""
    values = {answers.get(p) for p in alive}
    if len(values) != 1:
        return None
    value = values.pop()
    if value is None or value[1] not in alive or value[0] <= newer_than:
        return None
    return value


def wait_agreed(observer, alive, newer_than=0, limit=LEADER_LIMIT):
    """Poll until everyone names the same leader. Returns: ((term, port), elapsed time) or (None, limit)."""
    start = time.monotonic()
    while time.monotonic() - start < limit:
        found = agreed(observer.poll(alive), alive, newer_than)
        if found:
            return found, time.monotonic() - start
        time.sleep(POLL)
    return None, limit


def write_config(path, ports):
    data = {"placement": "ring", "vnodes": 50, "replicas": 2, "self_healing": True,
            "servers": [{"host": HOST, "port": p} for p in ports]}
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def measure(base_port, reps, seed=None):
    """Kill the leader reps times; one row (dict) per repetition. Also returns the Observer."""
    rng = random.Random(seed)
    ports = [base_port + i for i in range(3)]
    observer = Observer()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "cluster.json")
        write_config(path, ports)
        servers = [{"host": HOST, "port": p} for p in ports]
        running = start_cluster(servers, cluster_file=path, quiet=True)
        try:
            for p in ports:
                if not wait_synced(HOST, p):
                    raise ClusterError(f"{p} was not ready at start-up")
            current, first = wait_agreed(observer, ports)
            if current is None:
                raise ClusterError("no common leader was elected at the start")
            print(f"  start: leader {current[1]}, term {current[0]} (seen within {first:.2f} s)", flush=True)

            for rep in range(1, reps + 1):
                old_term, victim = current
                time.sleep(rng.uniform(0.0, 0.5))              # a random moment in the heartbeat interval
                stop_server(running, victim)
                t_kill = time.monotonic()
                alive = [p for p in ports if p != victim]
                current, _ = wait_agreed(observer, alive, newer_than=old_term)
                took = time.monotonic() - t_kill
                if current is None:
                    rows.append({"rep": rep, "killed": victim, "old_term": old_term, "new_term": "",
                                 "new_leader": "", "seconds": "", "term_jump": ""})
                    print(f"  {rep:>2}: {victim} killed -> NO new leader within {LEADER_LIMIT:g} s", flush=True)
                    break
                rows.append({"rep": rep, "killed": victim, "old_term": old_term, "new_term": current[0],
                             "new_leader": current[1], "seconds": round(took, 3),
                             "term_jump": current[0] - old_term})
                print(f"  {rep:>2}: leader {victim} (term {old_term}) killed -> new leader {current[1]}, "
                      f"term {current[0]}, {took:.2f} s", flush=True)

                # Bring the killed server back; wait until it knows the new leader too (so the next repetition starts clean)
                restart_server(running, victim, quiet=True)
                wait_synced(HOST, victim)
                back, _ = wait_agreed(observer, ports, newer_than=old_term)
                if back is None:
                    raise ClusterError(f"no common leader after {victim} restarted")
                current = back
        finally:
            stop_cluster(running)
    return rows, observer


def summary(values):
    if not values:
        return "–"
    return (f"median {statistics.median(values):.2f} s (min {min(values):.2f}, "
            f"max {max(values):.2f}, n = {len(values)})").replace(".", ",")


def main():
    parser = argparse.ArgumentParser(description="Level 5: leader election time and election safety")
    parser.add_argument("--reps", type=int, default=10, help="number of times the leader is killed (default 10)")
    parser.add_argument("--base-port", type=int, default=5400, help="first port (default 5400)")
    parser.add_argument("--offline", action="store_true", help="prediction only; do not start servers")
    parser.add_argument("--seed", type=int, default=None, help="random seed for the kill moments")
    parser.add_argument("--csv", default=None, help="write the repetitions to this file")
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps must be at least 1")

    predicted = predict()
    print(f"Prediction (Sim, {SIM_RUNS} scenarios, election timeout 1.5-3 s, LEAD 0.5 s): {summary(predicted)}")
    if args.offline:
        return

    print(f"\nMeasurement: 3 servers, ports {args.base_port}-{args.base_port + 2}, {args.reps} repetitions")
    try:
        rows, observer = measure(args.base_port, args.reps, args.seed)
    except ClusterError as e:
        raise SystemExit(f"Error: {e}")

    times = [r["seconds"] for r in rows if r["seconds"] != ""]
    jumps = [r["term_jump"] for r in rows if r["term_jump"] != ""]
    print("\n| Repetition | Killed leader | Old term | New leader | New term | Time (s) |")
    print("|---|---|---|---|---|---|")
    for r in rows:
        secs = f"{r['seconds']:.2f}".replace(".", ",") if r["seconds"] != "" else "–"
        print(f"| {r['rep']} | {r['killed']} | {r['old_term']} | {r['new_leader'] or '–'} | "
              f"{r['new_term'] or '–'} | {secs} |")
    print(f"\nTahmin: {summary(predicted)}")
    print(f"Measurement:  {summary(times)}")
    extra = sum(1 for j in jumps if j > 1)
    print(f"Term jump > 1 (first round without result, split vote): {extra}/{len(jumps)}")
    bad = observer.violations()
    print(f"Election safety: {observer.answers} LEADER answers, {len(observer.by_term)} different terms; "
          + ("two leaders in the same term were NEVER seen." if not bad else f"VIOLATION: {bad}"))

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["rep", "killed", "old_term", "new_term", "new_leader",
                                                   "seconds", "term_jump"])
            writer.writeheader()
            writer.writerows(rows)
        print(f"CSV: {args.csv}")
    if bad or len(times) < len(rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
