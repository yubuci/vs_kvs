"""Level 4 cluster helpers: stop_server, restart_server, wait_synced, --replicas.

Tested with real servers (a Level 3 cluster; stop/restart are not specific to Level 4) and, for
wait_synced, with a fake server that answers ERR SYNCING.

Run (from the repository root; ~10 s):
    python -m unittest tests.test_cluster_tools -v
"""

import json
import os
import socket
import tempfile
import threading
import time
import unittest

from client.client import KVClient, KVError
from common.protocol import ENCODING, encode_line, read_line
from common.ring import make_placement, node_id
from scripts.start_cluster import (
    ERR_SYNCING, ClusterError, build_command, restart_server, start_cluster, stop_cluster,
    stop_server, wait_synced, write_shard_config,
)
from tests.test_sharding_cluster import HOST, free_ports, port_of


class FakeSyncingServer:
    """A server that answers GET as scripted.

    answer(key, n) -> answer line; n is the number of GETs received so far.
    Every connection in its own thread (wait_synced may connect several times).
    """

    def __init__(self, answer):
        self.answer = answer
        self.count = 0
        self.lock = threading.Lock()
        self.sock = socket.socket()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((HOST, 0))
        self.sock.listen(8)
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            reader = conn.makefile("r", encoding=ENCODING, newline="\n")
            while True:
                line = read_line(reader)
                if line is None:
                    return
                with self.lock:
                    n = self.count
                    self.count += 1
                conn.sendall(encode_line(self.answer(line.split(" ")[1], n)))
        except OSError:
            pass
        finally:
            conn.close()

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sock.close()


class TestWaitSynced(unittest.TestCase):
    def fake(self, answer):
        srv = FakeSyncingServer(answer)
        self.addCleanup(srv.close)
        return srv

    def test_true_when_syncing_ends(self):
        # The first 15 GETs get ERR SYNCING, then NOT_FOUND
        srv = self.fake(lambda key, n: ERR_SYNCING if n < 15 else "NOT_FOUND")
        t0 = time.monotonic()
        self.assertTrue(wait_synced(HOST, srv.port, timeout=5))
        self.assertGreaterEqual(srv.count, 16)
        self.assertLess(time.monotonic() - t0, 4)

    def test_skips_unowned_keys(self):
        # probe0..probe2 do not belong to this server (WRONG_NODE); it owns probe3 and is ready
        seen = []
        def answer(key, n):
            seen.append(key)
            return "ERR WRONG_NODE 5001" if key in ("probe0", "probe1", "probe2") else "NOT_FOUND"
        srv = self.fake(answer)
        self.assertTrue(wait_synced(HOST, srv.port, timeout=2))
        self.assertEqual(seen, ["probe0", "probe1", "probe2", "probe3"])

    def test_wrong_node_is_not_taken_as_syncing(self):
        # WRONG_NODE does NOT mean "ready": if probe3 is still SYNCING, keep waiting
        def answer(key, n):
            if key != "probe3":
                return "ERR WRONG_NODE 5001"
            return ERR_SYNCING if n < 10 else "VALUE x"
        srv = self.fake(answer)
        self.assertTrue(wait_synced(HOST, srv.port, timeout=5))
        self.assertGreaterEqual(srv.count, 11)

    def test_false_if_it_never_finishes(self):
        srv = self.fake(lambda key, n: ERR_SYNCING)
        t0 = time.monotonic()
        self.assertFalse(wait_synced(HOST, srv.port, timeout=0.6))
        self.assertLess(time.monotonic() - t0, 2.0)

    def test_true_if_owner_of_none(self):
        srv = self.fake(lambda key, n: "ERR WRONG_NODE 5001")
        self.assertTrue(wait_synced(HOST, srv.port, timeout=2, probes=8))
        self.assertEqual(srv.count, 8)

    def test_false_if_server_down(self):
        port = free_ports(1)[0]
        self.assertFalse(wait_synced(HOST, port, timeout=0.5))


class TestBuildCommandReplicas(unittest.TestCase):
    def test_replicas_on_command_line(self):
        server = {"host": HOST, "port": 5000}
        cmd = build_command(server, [server], False, cluster_file="x.json", replicas=2)
        self.assertEqual(cmd[-2:], ["--replicas", "2"])

    def test_not_added_without_replicas(self):
        server = {"host": HOST, "port": 5000}
        cmd = build_command(server, [server], False, cluster_file="x.json")
        self.assertNotIn("--replicas", cmd)

    def test_write_shard_config_replicas(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "c.json")
            servers = [{"host": HOST, "port": 5000}]
            write_shard_config(path, servers)
            with open(path, encoding="utf-8") as f:
                self.assertNotIn("replicas", json.load(f))      # the Level 3 file did not change
            write_shard_config(path, servers, replicas=2)
            with open(path, encoding="utf-8") as f:
                self.assertEqual(json.load(f)["replicas"], 2)


class TestStopRestart(unittest.TestCase):
    """A real 3-server Level 3 cluster."""

    def setUp(self):
        self.ports = free_ports(3)
        self.servers = [{"host": HOST, "port": p} for p in self.ports]
        self.tmp = tempfile.TemporaryDirectory()
        self.cluster_file = os.path.join(self.tmp.name, "cluster.json")
        write_shard_config(self.cluster_file, self.servers)
        self.running = start_cluster(self.servers, cluster_file=self.cluster_file, quiet=True)
        self.place = make_placement("ring", [node_id(HOST, p) for p in self.ports], 50)

    def tearDown(self):
        stop_cluster(self.running)
        self.tmp.cleanup()

    def owned_key(self, port):
        """A key owned by port."""
        return next(f"k{i}" for i in range(1000) if port_of(self.place(f"k{i}")) == port)

    def ask(self, port, line):
        with KVClient(HOST, port, timeout=1.0) as c:
            return c.send_command(line)

    def test_stopped_server_unreachable_others_work(self):
        a, b, _ = self.ports
        stop_server(self.running, a)
        with self.assertRaises(KVError):
            self.ask(a, "STATS")
        self.assertEqual(self.ask(b, "STATS"), "STATS 0")
        self.assertEqual(len(self.running), 3)               # the list did not change

    def test_restart_same_settings_empty_store(self):
        a = self.ports[0]
        key = self.owned_key(a)
        other = self.owned_key(self.ports[1])
        self.assertEqual(self.ask(a, f"SET {key} v"), "OK")
        old_pid = dict((s["port"], p) for s, p in self.running)[a].pid

        stop_server(self.running, a)
        proc = restart_server(self.running, a, quiet=True)

        self.assertNotEqual(proc.pid, old_pid)
        self.assertIs(dict((s["port"], p) for s, p in self.running)[a], proc)   # the new one in the list
        self.assertEqual(self.ask(a, f"GET {key}"), "NOT_FOUND")    # memory: the data is gone
        # Started with the same --cluster: it still answers WRONG_NODE for another server's key
        self.assertEqual(self.ask(a, f"GET {other}"), f"ERR WRONG_NODE {self.ports[1]}")
        self.assertTrue(wait_synced(HOST, a, timeout=2))         # Level 3: no SYNCING

    def test_running_server_cannot_be_restarted(self):
        with self.assertRaises(ClusterError):
            restart_server(self.running, self.ports[0], quiet=True)

    def test_unknown_port(self):
        with self.assertRaises(ClusterError):
            stop_server(self.running, 1)

    def test_stopping_twice_is_harmless(self):
        stop_server(self.running, self.ports[2])
        stop_server(self.running, self.ports[2])

    def test_stop_cluster_stops_restarted_server_too(self):
        a = self.ports[0]
        stop_server(self.running, a)
        proc = restart_server(self.running, a, quiet=True)
        stop_cluster(self.running)
        self.assertIsNotNone(proc.poll())

    def test_appended_to_log_file(self):
        # A separate cluster: start with log_dir; on restart the old log must not be deleted
        stop_cluster(self.running)
        ports = free_ports(3)
        servers = [{"host": HOST, "port": p} for p in ports]
        write_shard_config(self.cluster_file, servers)
        log_dir = os.path.join(self.tmp.name, "logs")
        self.running = start_cluster(servers, cluster_file=self.cluster_file, log_dir=log_dir)
        path = os.path.join(log_dir, f"{ports[0]}.log")
        time.sleep(0.3)
        stop_server(self.running, ports[0])
        size_before = os.path.getsize(path)
        restart_server(self.running, ports[0], log_dir=log_dir)
        stop_cluster(self.running)
        self.assertGreater(size_before, 0)
        self.assertGreater(os.path.getsize(path), size_before)


if __name__ == "__main__":
    unittest.main()
