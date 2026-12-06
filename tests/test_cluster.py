"""Level 2 integration tests: 3 real servers (1 primary, 2 backups), separate processes.

The difference from the unit tests: nothing is faked here. The servers are really started,
stopped and restarted with scripts/start_cluster.py; the clients talk over real TCP connections.

Every test uses its own free ports (no clash with a running cluster).

Run (from the repository root; takes about 15-30 s):
    python -m unittest tests.test_cluster -v
"""

import socket
import subprocess
import threading
import time
import unittest

from client.client import ClusterClient, KVClient, KVError
from common.protocol import RESP_OK, format_not_primary
from scripts.start_cluster import REPO_ROOT, build_command, start_cluster, stop_cluster, wait_ready

HOST = "127.0.0.1"
CONVERGE_TIMEOUT = 5.0   # seconds; maximum wait for the backups to catch up with the primary


def free_ports(n):
    """Gets n free ports from the operating system."""
    socks, ports = [], []
    for _ in range(n):
        s = socket.socket()
        s.bind((HOST, 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports


def ask(port, line, timeout=3.0):
    """Sends a single command to a single server."""
    with KVClient(HOST, port, timeout=timeout) as c:
        return c.send_command(line)


def contents(port, keys):
    """Values of the given keys on the server: {key: answer line}. Uses a single connection."""
    with KVClient(HOST, port) as c:
        return {k: c.send_command(f"GET {k}") for k in keys}


def wait_until(condition, timeout=CONVERGE_TIMEOUT, step=0.1):
    """Waits until condition() is True. Returns False on timeout (the test asserts itself)."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(step)
    return condition()


class ClusterTestBase(unittest.TestCase):
    """Sets up a clean cluster for every test and stops it at the end."""

    def setUp(self):
        p, b1, b2 = free_ports(3)
        self.primary, self.backup1, self.backup2 = p, b1, b2
        self.servers = [
            {"host": HOST, "port": p, "role": "primary"},
            {"host": HOST, "port": b1, "role": "backup"},
            {"host": HOST, "port": b2, "role": "backup"},
        ]
        self.running = start_cluster(self.servers, quiet=True)

    def tearDown(self):
        stop_cluster(self.running)

    # --- helpers --------------------------------------------------------------

    def proc_of(self, port):
        for server, proc in reversed(self.running):    # the newest one if it was restarted
            if server["port"] == port:
                return proc
        raise KeyError(port)

    def kill(self, port):
        """Stops the server (like a crash: the process is terminated, the data is gone because it is in RAM)."""
        proc = self.proc_of(port)
        proc.terminate()
        proc.wait(timeout=5)

    def restart(self, port):
        """Restarts a stopped server with the same role and parameters.

        A backup pulls SYNC from the primary at start-up. wait_ready only checks "is it
        listening"; the tests wait for the SYNC to finish separately with wait_until.
        """
        server = next(s for s in self.servers if s["port"] == port)
        proc = subprocess.Popen(build_command(server, self.servers, True), cwd=REPO_ROOT,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.running.append((server, proc))
        wait_ready(proc, HOST, port)

    def write(self, items):
        """Sends SETs to the primary one after another; checks that all are OK."""
        with KVClient(HOST, self.primary) as c:
            for key, value in items:
                self.assertEqual(c.send_command(f"SET {key} {value}"), RESP_OK, key)

    def assert_same_as_primary(self, port, keys):
        """Waits until the server on port has the same values as the primary for the given keys, and checks it."""
        expected = contents(self.primary, keys)
        same = wait_until(lambda: contents(port, keys) == expected
                          and ask(port, "STATS") == ask(self.primary, "STATS"))
        if not same:
            # Show the difference in a readable way
            got = contents(port, keys)
            diff = {k: (expected[k], got[k]) for k in keys if expected[k] != got[k]}
            self.fail(f"{port} did not catch up with the primary within {CONVERGE_TIMEOUT:g} s. "
                      f"STATS {ask(port, 'STATS')} / {ask(self.primary, 'STATS')}, "
                      f"{len(diff)} keys differ, e.g. {list(diff.items())[:3]}")


class TestReplication(ClusterTestBase):

    def test_writes_are_copied_to_three_servers(self):
        items = [(f"k{i:03d}", f"value {i} çğışöü  two spaces") for i in range(100)]
        self.write(items)
        keys = [k for k, _ in items]
        for port in (self.backup1, self.backup2):
            self.assert_same_as_primary(port, keys)
        self.assertEqual(ask(self.backup1, "STATS"), "STATS 100")

    def test_update_is_copied_too(self):
        self.write([("k1", "old"), ("k1", "new")])
        self.assert_same_as_primary(self.backup1, ["k1"])
        self.assertEqual(ask(self.backup2, "GET k1"), "VALUE new")


class TestRoller(ClusterTestBase):

    def test_backup_rejects_client_set(self):
        self.assertEqual(ask(self.backup1, "SET x y"), format_not_primary(self.primary))
        self.assertEqual(ask(self.primary, "STATS"), "STATS 0")    # not written anywhere

    def test_cluster_client_redirected_from_backup_to_primary(self):
        # The list deliberately starts with a backup: GET reads from it, SET goes to the primary
        servers = [self.servers[1], self.servers[2], self.servers[0]]
        with ClusterClient(servers) as c:
            self.assertEqual(c.send_command("SET a 1"), RESP_OK)
        self.assert_same_as_primary(self.backup1, ["a"])


class TestFailures(ClusterTestBase):

    def test_primary_down_get_works_set_does_not(self):
        self.write([(f"k{i}", f"v{i}") for i in range(20)])
        self.assert_same_as_primary(self.backup1, [f"k{i}" for i in range(20)])
        self.kill(self.primary)

        # no data that got OK was lost: it is read from the backups
        self.assertEqual(ask(self.backup1, "GET k7"), "VALUE v7")
        self.assertEqual(ask(self.backup2, "GET k19"), "VALUE v19")

        with ClusterClient(self.servers) as c:
            self.assertEqual(c.send_command("GET k3"), "VALUE v3")   # the primary is skipped, a backup answers
            with self.assertRaises(KVError):                         # no failover (Level 5)
                c.send_command("SET new x")

    def test_restarted_backup_catches_up_with_sync(self):
        first = [(f"a{i}", f"v{i}") for i in range(30)]
        self.write(first)
        self.kill(self.backup1)

        # While the backup is down: new keys and an update of an existing key
        second = [(f"b{i}", f"w{i}") for i in range(50)] + [("a0", "current")]
        self.write(second)
        self.restart(self.backup1)

        keys = sorted({k for k, _ in first + second})
        self.assert_same_as_primary(self.backup1, keys)
        self.assertEqual(ask(self.backup1, "GET a0"), "VALUE current")

        # After SYNC, REPL arrives again too (the backup is "alive" again)
        self.write([("later", "x")])
        self.assert_same_as_primary(self.backup1, keys + ["later"])

    def test_no_loss_with_sync_during_writes(self):
        # Writes go on continuously in the background while the backup is down and while it restarts.
        # If the order in serve_sync (mark_alive first, then snapshot) were wrong,
        # the writes in between would never reach the backup.
        #
        # Every write uses a UNIQUE key. The first version wrote 150 keys over and over in a
        # loop: a write lost in the window was made up for with REPL when the same key was written
        # again a few ms later, so the error never showed (the test passed even with the wrong
        # order). With unique keys a loss cannot be covered up afterwards.
        max_keys = 220                      # stay below the 256 limit
        keys = []
        stop = threading.Event()
        errors = []

        def writer():
            try:
                with KVClient(HOST, self.primary) as c:
                    for i in range(max_keys):
                        if stop.is_set():
                            break
                        key = f"w{i:03d}"
                        if c.send_command(f"SET {key} v{i}") != RESP_OK:
                            errors.append(key)
                        keys.append(key)
                        time.sleep(0.01)    # write for ~2-3 s, do not fill up the limit early
            except KVError as e:
                errors.append(str(e))

        t = threading.Thread(target=writer)
        t.start()
        try:
            time.sleep(0.5)
            self.kill(self.backup1)
            time.sleep(0.5)
            self.restart(self.backup1)       # SYNC starts while writing is going on
            time.sleep(1.0)
        finally:
            stop.set()
            t.join(timeout=10)

        self.assertEqual(errors, [])
        self.assert_same_as_primary(self.backup1, keys)
        self.assert_same_as_primary(self.backup2, keys)    # the backup that was never stopped is consistent too

    def test_primary_keeps_writing_with_both_backups_down(self):
        self.kill(self.backup1)
        self.kill(self.backup2)
        # With the first SET the dead backups are noticed and marked "behind". On Windows a refused
        # connection is reported late, so this first SET can take ~2 s.
        self.assertEqual(ask(self.primary, "SET first x", timeout=10), RESP_OK)
        # The following ones must no longer wait for the dead backups
        t0 = time.monotonic()
        self.write([(f"k{i}", "v") for i in range(20)])
        self.assertLess(time.monotonic() - t0, 2.0)
        self.assertEqual(ask(self.primary, "STATS"), "STATS 21")


if __name__ == "__main__":
    unittest.main()
