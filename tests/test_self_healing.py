"""Level 5 integration tests: three real server processes with "self_healing": true (plan 7, Aşama B).

Every test starts its own cluster on free ports (temporary servers_level5.json-style file).
Expected state is computed BEFOREHAND with make_owners for the view the cluster should reach;
"repaired" means: every owner of every key in that view returns the right value. Nothing here
looks into the servers: view changes are seen from the outside, through ownership (WRONG_NODE)
and through the data.

Covered:
    - at start exactly one leader, every server agrees; ownership = Level 4 (full view)
    - a follower dies: within seconds the view has two servers, every key is on both
    - the leader dies: a new leader (higher term), then the same repair
    - the dead server restarts: it is taken back and serves its own keys again
    - after a repair a second failure loses nothing (in Level 4 this lost keys)
    - chaos: 10 rounds of random kill/restart (at least 2 servers up), writes in between
    - a file without self_healing still behaves like Level 4 (no PING, no repair)

Run (from the repository root; about 1.5-2 minutes):
    python -m unittest tests.test_self_healing -v
"""

import json
import os
import random
import tempfile
import time
import unittest

from client.client import KVClient, KVError
from common.protocol import ERR_UNKNOWN, RESP_OK, parse_leader
from common.ring import make_owners, node_id
from scripts.start_cluster import restart_server, start_cluster, stop_cluster, stop_server, wait_synced
from tests.test_sharding_cluster import HOST, free_ports, port_of

VNODES = 50
TIMEOUT = 5.0            # per request; a write may wait for a REPL to a dead owner (1 s)
REPAIR_LIMIT = 15.0      # s; expected 1.5-5 s (plan 7), generous for slow CI / Windows
N_KEYS = 120             # with one server down the other two hold every key: stay < 256


def write_healing_config(path, ports, self_healing=True):
    data = {"placement": "ring", "vnodes": VNODES, "replicas": 2,
            "servers": [{"host": HOST, "port": p} for p in ports]}
    if self_healing:
        data["self_healing"] = True
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def wait_until(predicate, limit, step=0.1):
    """True as soon as predicate() is true, False after `limit` s."""
    end = time.monotonic() + limit
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(step)
    return False


class HealingClusterBase(unittest.TestCase):
    SELF_HEALING = True

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ports = free_ports(3)
        self.nodes = [node_id(HOST, p) for p in self.ports]
        path = os.path.join(self.tmp.name, "cluster.json")
        write_healing_config(path, self.ports, self.SELF_HEALING)
        self.servers = [{"host": HOST, "port": p} for p in self.ports]
        # Server logs go to files: on a failure the relevant lines are printed (see log_summary)
        self.log_dir = os.path.join(self.tmp.name, "logs")
        self.running = start_cluster(self.servers, cluster_file=path, log_dir=self.log_dir)
        self.down = set()
        self.expected = {}               # key -> value the cluster must return
        for p in self.ports:
            self.assertTrue(wait_synced(HOST, p), f"{p} did not finish its start-up recovery")

    def tearDown(self):
        stop_cluster(self.running)
        self.tmp.cleanup()

    # --- cluster control -------------------------------------------------------------

    def alive(self):
        return [p for p in self.ports if p not in self.down]

    def kill(self, port):
        stop_server(self.running, port)
        self.down.add(port)

    def restart(self, port):
        restart_server(self.running, port, log_dir=self.log_dir)
        self.down.discard(port)

    # --- requests ----------------------------------------------------------------------

    def ask(self, port, line, timeout=TIMEOUT):
        try:
            with KVClient(HOST, port, timeout=timeout) as c:
                return c.send_command(line)
        except KVError:
            return None

    def leaders(self):
        """{port: (term, leader port or None)} as every alive server sees it."""
        result = {}
        for p in self.alive():
            parsed = parse_leader(self.ask(p, "LEADER") or "")
            result[p] = parsed
        return result

    def agreed_leader(self):
        """The leader port if every alive server names the same one in the same term, else None."""
        seen = set(self.leaders().values())
        if len(seen) == 1:
            _term, leader = seen.pop() or (None, None)
            # right after a kill the survivors still name the dead leader until their timeout
            return leader if leader in self.alive() else None
        return None

    def wait_leader(self, limit=REPAIR_LIMIT):
        found = []
        ok = wait_until(lambda: found.append(self.agreed_leader()) or found[-1] is not None, limit)
        self.assertTrue(ok, f"no single leader: {self.leaders()}")
        return found[-1]

    LOG_WORDS = ("view", "repair", "rejoin", "READY", "leader", "failure detector", "toparlanma",
                 "SYNC", "Traceback", "Error", "error", "failed", "VIEW")

    def log_summary(self, per_server=60):
        """The interesting lines of every server's log (for failure messages)."""
        parts = []
        for p in self.ports:
            path = os.path.join(self.log_dir, f"{p}.log")
            try:
                with open(path, encoding="utf-8", errors="replace") as f:
                    lines = [l.rstrip() for l in f if any(w in l for w in self.LOG_WORDS)]
            except OSError as e:
                lines = [f"(no log: {e})"]
            parts.append(f"--- server {p} (last {per_server} relevant lines) ---")
            parts.extend(lines[-per_server:])
        return "\n".join(parts)

    # --- data ----------------------------------------------------------------------------

    def owners(self, ports):
        """Ownership function of a view (list of ports), in node_id form."""
        ids = [n for n in self.nodes if port_of(n) in ports]
        return make_owners("ring", ids, min(2, len(ids)), VNODES)

    def write(self, keys, tag="v"):
        """Write each key to its first owner in the current (alive) view; must answer OK."""
        owners = self.owners(self.alive())
        for k in keys:
            value = f"{tag}_{k}"
            port = port_of(owners(k)[0])
            self.assertEqual(self.ask(port, f"SET {k} {value}"), RESP_OK, f"SET {k} on {port}")
            self.expected[k] = value

    def missing(self, view_ports=None):
        """[(key, port)] for every owner (in the view of the alive servers) that lacks the right value."""
        view_ports = view_ports or self.alive()
        owners = self.owners(view_ports)
        clients = {p: KVClient(HOST, p, timeout=TIMEOUT) for p in view_ports}
        result = []
        try:
            for k, value in self.expected.items():
                for n in owners(k):
                    p = port_of(n)
                    try:
                        answer = clients[p].send_command(f"GET {k}")
                    except KVError:
                        answer = None
                    if answer != f"VALUE {value}":
                        result.append((k, p))
        finally:
            for c in clients.values():
                c.close()
        return result

    def wait_repaired(self, limit=REPAIR_LIMIT):
        """Wait until every key is on both owners of the current view. Returns the seconds it took."""
        t0 = time.monotonic()
        last = []
        ok = wait_until(lambda: not last.append(self.missing()) and not last[-1], limit, step=0.2)
        if not ok:
            samples = [f"GET {k} on {p} -> {self.ask(p, f'GET {k}')!r}" for k, p in last[-1][:3]]
            self.fail(f"not repaired after {limit} s; {len(last[-1])} copies missing, "
                      f"e.g. {last[-1][:5]}\n  alive {self.alive()}, down {sorted(self.down)}, "
                      f"leaders {self.leaders()}\n  " + "\n  ".join(samples) + "\n" + self.log_summary())
        return time.monotonic() - t0


class TestSelfHealing(HealingClusterBase):

    def test_baslangicta_tek_leader_ve_tam_view(self):
        leader = self.wait_leader()
        self.assertIn(leader, self.ports)
        terms = {t for t, _ in self.leaders().values()}
        self.assertEqual(len(terms), 1)
        # full view = Level 4 ownership: the third server answers WRONG_NODE <first owner>
        owners = self.owners(self.ports)
        for k in [f"s{i}" for i in range(30)]:
            first = port_of(owners(k)[0])
            third = next(p for p in self.ports if node_id(HOST, p) not in owners(k))
            self.assertEqual(self.ask(third, f"GET {k}"), f"ERR WRONG_NODE {first}")

    def test_follower_olunce_iki_sunucu_her_key_iki_kopyada(self):
        leader = self.wait_leader()
        self.write([f"k{i}" for i in range(N_KEYS)])
        victim = next(p for p in self.ports if p != leader)
        self.kill(victim)
        took = self.wait_repaired()
        # both survivors now hold EVERY key
        for p in self.alive():
            self.assertEqual(self.ask(p, "STATS"), f"STATS {N_KEYS}")
        self.assertEqual(self.agreed_leader(), leader)      # the leader did not change
        print(f"\n  follower {victim} down: repaired after {took:.1f} s (incl. polling)")

    def test_leader_olunce_yeni_leader_ve_onarim(self):
        leader = self.wait_leader()
        term_before = self.leaders()[leader][0]
        self.write([f"k{i}" for i in range(N_KEYS)])
        self.kill(leader)
        new_leader = self.wait_leader()
        self.assertNotEqual(new_leader, leader)
        self.assertGreater(self.leaders()[new_leader][0], term_before)
        took = self.wait_repaired()
        for p in self.alive():
            self.assertEqual(self.ask(p, "STATS"), f"STATS {N_KEYS}")
        print(f"\n  leader {leader} down: new leader {new_leader}, repaired after {took:.1f} s")

    def test_yeniden_baslayan_sunucu_kendi_keylerini_geri_aliyor(self):
        leader = self.wait_leader()
        self.write([f"k{i}" for i in range(N_KEYS)])
        victim = next(p for p in self.ports if p != leader)
        self.kill(victim)
        self.wait_repaired()
        self.write([f"d{i}" for i in range(20)], tag="during")       # written while it was down
        self.restart(victim)
        self.wait_repaired()          # alive = all three again: every owner of the full view
        owners = self.owners(self.ports)
        own = [k for k in self.expected if node_id(HOST, victim) in owners(k)]
        self.assertTrue(own)
        for k in own:
            self.assertEqual(self.ask(victim, f"GET {k}"), f"VALUE {self.expected[k]}", k)

    def test_onarimdan_sonra_ikinci_ariza_veri_kaybetmiyor(self):
        leader = self.wait_leader()
        self.write([f"k{i}" for i in range(N_KEYS)])
        first = next(p for p in self.ports if p != leader)
        self.kill(first)
        self.wait_repaired()
        second = next(p for p in self.alive() if p != leader)
        self.kill(second)                         # no majority any more: view stays as it is
        last = self.alive()[0]
        lost = [k for k, v in self.expected.items() if self.ask(last, f"GET {k}") != f"VALUE {v}"]
        self.assertEqual(lost, [], "Level 4 lost these keys; Level 5 must not")

    def test_kaos_10_tur(self):
        rng = random.Random(int(os.environ.get("CHAOS_SEED", "5")))
        self.wait_leader()
        self.write([f"k{i}" for i in range(100)])
        log = []
        for rnd in range(10):
            if not self.down:
                victim = rng.choice(self.ports)
                self.kill(victim)
                action = f"kill {victim}"
            else:
                victim = next(iter(self.down))
                self.restart(victim)
                action = f"start {victim}"
            took = self.wait_repaired()
            # writes between the rounds: 5 new keys and 5 updates of old ones
            self.write([f"r{rnd}_{i}" for i in range(5)])
            self.write(rng.sample([k for k in self.expected if k.startswith("k")], 5), tag=f"u{rnd}")
            log.append(f"{action} ({took:.1f} s)")
        if self.down:
            self.restart(next(iter(self.down)))
        self.wait_repaired()
        self.assertEqual(self.missing(self.ports), [])
        print("\n  chaos: " + ", ".join(log))


class TestOhneSelfHealing(HealingClusterBase):
    """Same cluster without "self_healing": exactly Level 4 (rule 2 of the plan)."""

    SELF_HEALING = False

    def test_ping_bilinmiyor_ve_onarim_yok(self):
        for p in self.ports:
            self.assertEqual(self.ask(p, f"PING {p}"), ERR_UNKNOWN)
            self.assertEqual(self.ask(p, "LEADER"), ERR_UNKNOWN)
        self.write([f"k{i}" for i in range(60)])
        victim = self.ports[2]
        full = self.owners(self.ports)
        self.kill(victim)
        time.sleep(3)                             # longer than detection + repair would take
        # ownership did not change: a key of the dead server is still refused by the third one
        k = next(k for k in self.expected if node_id(HOST, victim) in full(k))
        third = next(p for p in self.alive() if node_id(HOST, p) not in full(k))
        self.assertEqual(self.ask(third, f"GET {k}"), f"ERR WRONG_NODE {port_of(full(k)[0])}")
        # and the survivors still hold exactly their Level 4 share
        for p in self.alive():
            share = sum(1 for key in self.expected if node_id(HOST, p) in full(key))
            self.assertEqual(self.ask(p, "STATS"), f"STATS {share}")


if __name__ == "__main__":
    unittest.main()
