"""Level 4 integration tests: 3 real servers, sharding + replication (replicas = 2).

Like the Level 3 tests (test_sharding_cluster.py), every test takes its own free ports and computes
the expected state BEFOREHAND with make_owners: which key is on which two servers, how many records
on every server, exactly which keys are rejected when the capacity is full. The servers are expected
to match this EXACTLY.

Reads mostly go directly to the servers (KVClient) instead of through ShardedClient's failover:
Windows makes a connection to a closed port wait ~2 s; going to the dead owner first for every key
would make the test take minutes. "The surviving owner returns the value" and "the client fails over
and gets the value" show the same thing; the client's failover is tested separately with a small
example (test_client_failover_example).

Run (from the repository root; ~30-60 s):
    python -m unittest tests.test_replicated_cluster -v
"""

import os
import tempfile
import unittest

from client.client import KVClient, ShardedClient
from common.protocol import ERR_FULL, MAX_KEYS, RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import (
    restart_server, start_cluster, stop_cluster, stop_server, wait_synced, write_shard_config,
)
from tests.test_sharding_cluster import HOST, free_ports, port_of

VNODES = 50
N_KEYS = 250             # 3 servers, 2 copies: ~167 records per server, below 256
# Time to wait for answers to direct questions. Reads never go to a dead server, but a
# WRITE while an owner is down waits for the server's REPL attempt to that owner: on Windows,
# connecting to a closed port uses up the Replicator's 1 s timeout (then the owner becomes "behind"
# and later writes do not wait). If the client also waited only 1 s, the first write's answer would not make it (seen on Windows).
TIMEOUT = 5.0


class ReplicatedClusterBase(unittest.TestCase):
    """Every test starts its own cluster; self.cluster() can start a new one within the same test."""

    REPLICAS = 2

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.running = []
        self.cluster()

    def tearDown(self):
        stop_cluster(self.running)
        self.tmp.cleanup()

    def cluster(self):
        """A new cluster on new free ports (the old one, if any, is stopped)."""
        stop_cluster(self.running)
        self.ports = free_ports(3)
        servers = [{"host": HOST, "port": p} for p in self.ports]
        self.nodes = [node_id(HOST, p) for p in self.ports]
        self.owners = make_owners("ring", self.nodes, self.REPLICAS, VNODES)
        self.servers = servers
        path = os.path.join(self.tmp.name, "cluster.json")
        write_shard_config(path, servers, replicas=self.REPLICAS)
        self.running = start_cluster(servers, cluster_file=path, quiet=True)
        for p in self.ports:
            self.assertTrue(wait_synced(HOST, p), f"{p} did not finish its start-up recovery")

    # --- helpers --------------------------------------------------------------------

    def ask(self, port, line):
        with KVClient(HOST, port, timeout=TIMEOUT) as c:
            return c.send_command(line)

    def owner_ports(self, key):
        return [port_of(n) for n in self.owners(key)]

    def write(self, keys, value_of=lambda k: f"v_{k}"):
        """Writes every key to its first owner. Returns: {key: answer}."""
        return {k: self.ask(self.owner_ports(k)[0], f"SET {k} {value_of(k)}") for k in keys}

    def predicted_counts(self, keys):
        counts = {p: 0 for p in self.ports}
        for k in keys:
            for p in self.owner_ports(k):
                counts[p] += 1
        return counts

    def unreadable(self, keys, down, value_of=lambda k: f"v_{k}"):
        """Keys for which NONE of the owners that are up returns the right value."""
        lost = []
        for k in keys:
            alive = [p for p in self.owner_ports(k) if p not in down]
            if not any(self.ask(p, f"GET {k}") == f"VALUE {value_of(k)}" for p in alive):
                lost.append(k)
        return lost


class TestReplicatedCluster(ReplicatedClusterBase):

    def test_every_key_on_exactly_two_owners(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.assertEqual(set(self.write(keys).values()), {RESP_OK})
        for k in keys:
            owners = self.owner_ports(k)
            self.assertEqual(len(set(owners)), 2)
            for p in owners:
                self.assertEqual(self.ask(p, f"GET {k}"), f"VALUE v_{k}", f"{k} is missing on its owner {p}")
            third = next(p for p in self.ports if p not in owners)
            self.assertEqual(self.ask(third, f"GET {k}"), f"ERR WRONG_NODE {owners[0]}")

    def test_stats_match_the_prediction(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        expected = self.predicted_counts(keys)
        actual = {p: int(self.ask(p, "STATS").split()[1]) for p in self.ports}
        self.assertEqual(actual, expected)
        self.assertEqual(sum(actual.values()), 2 * N_KEYS)      # STATS counts copies

    def test_write_to_backup_is_copied_too(self):
        # Both owners accept writes (3.1); a key written to the backup goes to the first owner with REPL
        keys = [f"y{i}" for i in range(40)]
        for k in keys:
            self.assertEqual(self.ask(self.owner_ports(k)[1], f"SET {k} v_{k}"), RESP_OK)
        for k in keys:
            self.assertEqual(self.ask(self.owner_ports(k)[0], f"GET {k}"), f"VALUE v_{k}")

    def test_no_key_lost_with_one_server_down(self):
        # Target: 0 (~33 % in Level 3). A separate, fresh cluster for every server.
        keys = [f"k{i}" for i in range(N_KEYS)]
        for i in range(3):
            with self.subTest(down=i):
                if i:
                    self.cluster()
                self.write(keys)
                down = self.ports[i]
                stop_server(self.running, down)
                self.assertEqual(self.unreadable(keys, {down}), [])

    def test_loss_with_two_servers_down_matches_prediction(self):
        # Keys whose two owners are both down are unreadable; exactly those (N = 2 survives a single failure)
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        down = set(self.ports[:2])
        for p in down:
            stop_server(self.running, p)
        expected = [k for k in keys if set(self.owner_ports(k)) <= down]
        self.assertEqual(self.unreadable(keys, down), expected)
        self.assertGreater(len(expected), 0)

    def test_no_single_copy_key_when_capacity_full(self):
        # Write one after another; a key with a full owner must get ERR FULL and stay nowhere.
        # Which keys are accepted is predicted exactly with make_owners.
        keys = [f"f{i}" for i in range(600)]
        counts = {p: 0 for p in self.ports}
        expected = {}
        for k in keys:
            owners = self.owner_ports(k)
            if any(counts[p] >= MAX_KEYS for p in owners):
                expected[k] = ERR_FULL
            else:
                expected[k] = RESP_OK
                for p in owners:
                    counts[p] += 1
        self.assertIn(ERR_FULL, expected.values())              # this test really fills up
        self.assertEqual(self.write(keys), expected)
        for k in keys:
            for p in self.owner_ports(k):
                got = self.ask(p, f"GET {k}")
                if expected[k] == RESP_OK:
                    self.assertEqual(got, f"VALUE v_{k}", f"{k} is missing on {p}")
                else:
                    self.assertEqual(got, "NOT_FOUND", f"rejected {k} remained on {p}")
        self.assertEqual({p: int(self.ask(p, "STATS").split()[1]) for p in self.ports}, counts)

    def test_client_failover_example(self):
        # ShardedClient with a small example: keys whose first owner is down are read from the backup
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        down = self.ports[0]
        stop_server(self.running, down)
        sample = [k for k in keys if self.owner_ports(k)[0] == down][:5]
        self.assertEqual(len(sample), 5)
        with ShardedClient(self.servers, "ring", VNODES, replicas=2, timeout=TIMEOUT) as c:
            for k in sample:
                self.assertEqual(c.send_command(f"GET {k}"), f"VALUE v_{k}")
                self.assertEqual(port_of(c.last_server()), self.owner_ports(k)[1])


class TestRecovery(ReplicatedClusterBase):
    """A restarting server recovers (recover_from_peers + ERR SYNCING)."""

    def restart(self, port):
        restart_server(self.running, port, quiet=True)
        self.assertTrue(wait_synced(HOST, port), f"{port} did not finish recovery")

    def test_restarted_server_recovers_its_keys(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        a = self.ports[0]
        stop_server(self.running, a)
        self.restart(a)
        mine = [k for k in keys if a in self.owner_ports(k)]
        for k in mine:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE v_{k}")
        # It did not fill up with other servers' keys: exactly its own records
        self.assertEqual(self.ask(a, "STATS"), f"STATS {len(mine)}")

    def test_key_written_while_down_on_owner_when_back(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        a = self.ports[0]
        stop_server(self.running, a)
        mine = [k for k in keys if a in self.owner_ports(k)]
        new = [f"n{i}" for i in range(200) if a in self.owner_ports(f"n{i}")][:20]
        other = lambda k: next(p for p in self.owner_ports(k) if p != a)
        for k in mine[:20]:                                     # update
            self.assertEqual(self.ask(other(k), f"SET {k} new_{k}"), RESP_OK)
        for k in new:                                           # new key
            self.assertEqual(self.ask(other(k), f"SET {k} v_{k}"), RESP_OK)
        self.restart(a)
        for k in mine[:20]:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE new_{k}")
        for k in new:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE v_{k}")

    def test_lamport_write_after_recovery_wins(self):
        # While the owner is down, the write goes to the backup; when the owner is back, the NEWER value
        # written to the owner must win on the backup too. If the owner's clock did not advance during
        # recovery, the new write's seq would stay small and the backup would drop it as "old" (the Lamport clock prevents exactly this).
        k = next(f"l{i}" for i in range(500) if self.owner_ports(f"l{i}")[0] == self.ports[0])
        a, b = self.owner_ports(k)
        for i in range(30):                                     # advance the backup's clock
            self.ask(b, f"SET {k} old{i}")
        stop_server(self.running, a)
        self.assertEqual(self.ask(b, f"SET {k} kapaliyken"), RESP_OK)
        self.restart(a)
        self.assertEqual(self.ask(a, f"GET {k}"), "VALUE kapaliyken")
        self.assertEqual(self.ask(a, f"SET {k} last"), RESP_OK)
        self.assertEqual(self.ask(a, f"GET {k}"), "VALUE last")
        self.assertEqual(self.ask(b, f"GET {k}"), "VALUE last")

    def test_every_server_goes_down_and_back_in_turn(self):
        # The three servers crash and come back one after another; at no step is a key lost, and at the end
        # every server holds the predicted number of records (complete recovery)
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        for p in self.ports:
            stop_server(self.running, p)
            self.assertEqual(self.unreadable(keys, {p}), [])
            self.restart(p)
        expected = self.predicted_counts(keys)
        self.assertEqual({p: int(self.ask(p, "STATS").split()[1]) for p in self.ports}, expected)

    def test_key_with_one_owner_left_gets_copy_back(self):
        # a key written while a was down is only on b; if b goes down after a comes back, the key must be read from a
        a = self.ports[0]
        stop_server(self.running, a)
        keys = [f"t{i}" for i in range(300) if a in self.owner_ports(f"t{i}")][:20]
        for k in keys:
            other = next(p for p in self.owner_ports(k) if p != a)
            self.assertEqual(self.ask(other, f"SET {k} v_{k}"), RESP_OK)
        self.restart(a)
        for p in self.ports[1:]:
            stop_server(self.running, p)
        for k in keys:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE v_{k}")


class TestReplicasOne(ReplicatedClusterBase):
    """replicas = 1: the same behaviour as Level 3 (no REPL, no SYNC)."""

    REPLICAS = 1

    def test_key_only_on_its_owner(self):
        keys = [f"k{i}" for i in range(100)]
        self.write(keys)
        self.assertEqual(sum(int(self.ask(p, "STATS").split()[1]) for p in self.ports), 100)

    def test_restarted_server_empty_and_ready_at_once(self):
        keys = [f"k{i}" for i in range(100)]
        self.write(keys)
        a = self.ports[0]
        stop_server(self.running, a)
        restart_server(self.running, a, quiet=True)
        self.assertEqual(self.ask(a, "STATS"), "STATS 0")       # Level 3: no recovery
        k = next(k for k in keys if self.owner_ports(k)[0] == a)
        self.assertEqual(self.ask(a, f"GET {k}"), "NOT_FOUND")  # not ERR SYNCING


if __name__ == "__main__":
    unittest.main()
