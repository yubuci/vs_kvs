"""Tests for server/sync.py (with real sockets, without server.py).

serve_sync is called directly from the test's own small primary; so both sides are tried
together without the SYNC wiring in server.py.

Run (from the repository root):
    python -m unittest tests.test_sync -v
"""

import logging
import socket
import threading
import time
import unittest

from common.protocol import ENCODING, MAX_KEYS, MAX_VALUE_LEN, encode_line, parse_line, read_line
from server.store import Store
from server.sync import pull_sync, recover_from_peers, serve_sync

HOST = "127.0.0.1"
BACKUP_PORT = 5999      # the "my port" given to pull_sync; nothing really listens on it, it is only written into the SYNC line


class FakeReplicator:
    """The part of the Replicator used by serve_sync: mark_alive and status."""

    def __init__(self, peers, events=None):
        self._status = {p: "behind" for p in peers}
        self.calls = []
        self.events = events if events is not None else []

    def mark_alive(self, host, port):
        self.calls.append((host, port))
        self.events.append("mark_alive")
        if (host, port) in self._status:
            self._status[(host, port)] = "alive"

    def status(self):
        return dict(self._status)


class SpyStore(Store):
    """A Store that records when snapshot() was called (for the order test)."""

    def __init__(self, events):
        super().__init__()
        self.events = events

    def snapshot(self):
        self.events.append("snapshot")
        return super().snapshot()


class TinyServer:
    """A single-purpose test server: calls handler(conn, addr) for every connection.

    Opened with port 0, so the operating system gives a free port (the tests do not clash).
    """

    def __init__(self, handler):
        self.handler = handler
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((HOST, 0))
        self.sock.listen(8)
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]
        self.errors = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, addr = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            conn.settimeout(5)
            try:
                self.handler(conn, addr)
            except Exception as e:            # an error in the test server must show up in the test
                self.errors.append(e)
            finally:
                conn.close()

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sock.close()


def primary_handler(store, replicator, want=None):
    """The same as the real flow: read the SYNC line, parse it, call serve_sync."""
    def handler(conn, addr):
        reader = conn.makefile("r", encoding=ENCODING, newline="\n")
        req = parse_line(read_line(reader))
        assert req.ok and req.cmd == "SYNC", req
        serve_sync(conn, store, replicator, addr[0], req.port, want=want)
    return handler


def scripted_handler(lines, close_early=False):
    """Reads the SYNC line and sends prepared lines (imitates a broken primary)."""
    def handler(conn, addr):
        reader = conn.makefile("r", encoding=ENCODING, newline="\n")
        read_line(reader)
        for line in lines:
            conn.sendall(encode_line(line))
        if close_early:
            return                            # close without sending END
    return handler


def free_port():
    """A port nobody listens on (so that the connection is refused)."""
    s = socket.socket()
    s.bind((HOST, 0))
    port = s.getsockname()[1]
    s.close()
    return port


class SyncTestBase(unittest.TestCase):
    def setUp(self):
        logging.disable(logging.WARNING)      # expected warnings must not clutter the test output
        self.servers = []

    def tearDown(self):
        logging.disable(logging.NOTSET)
        for s in self.servers:
            s.close()
            self.assertEqual(s.errors, [], "error in the test server")

    def start(self, handler):
        srv = TinyServer(handler)
        self.servers.append(srv)
        return srv


class TestSyncRoundTrip(SyncTestBase):
    """serve_sync + pull_sync together."""

    def sync_into(self, primary_store, backup_store, replicator=None):
        srv = self.start(primary_handler(primary_store, replicator))
        return pull_sync(HOST, srv.port, BACKUP_PORT, backup_store)

    def test_empty_store(self):
        backup = Store()
        self.assertEqual(self.sync_into(Store(), backup), 0)
        self.assertEqual(backup.count(), 0)

    def test_full_store_256_records(self):
        primary = Store()
        for i in range(MAX_KEYS):
            primary.set(f"k{i:03d}", f"value {i} çğışöü  two spaces ")
        backup = Store()
        self.assertEqual(self.sync_into(primary, backup), MAX_KEYS)
        # exactly the same, including the seqs
        self.assertEqual(backup.snapshot(), primary.snapshot())

    def test_longest_value(self):
        primary = Store()
        primary.set("long", "x" * MAX_VALUE_LEN)
        backup = Store()
        self.assertEqual(self.sync_into(primary, backup), 1)
        self.assertEqual(backup.get("long"), "x" * MAX_VALUE_LEN)

    def test_newer_value_on_backup_is_not_overwritten(self):
        primary = Store()
        primary.set("a", "old")              # seq 1
        primary.set("b", "primary")           # seq 2
        backup = Store()
        backup.apply_replicated("a", "new", 10)     # let a newer value have arrived with REPL
        backup.apply_replicated("b", "very old", 1)  # b on the backup is older
        self.sync_into(primary, backup)
        self.assertEqual(backup.get("a"), "new")      # seq 10 > 1: kept
        self.assertEqual(backup.get("b"), "primary")   # seq 2 > 1: updated

    def test_sync_twice_same_result(self):
        primary = Store()
        for i in range(20):
            primary.set(f"k{i}", f"v{i}")
        backup = Store()
        self.sync_into(primary, backup)
        self.sync_into(primary, backup)
        self.assertEqual(backup.snapshot(), primary.snapshot())

    def test_replicator_none(self):
        # A server without a role: no replicator, serve_sync must still work
        primary = Store()
        primary.set("k", "v")
        backup = Store()
        self.assertEqual(self.sync_into(primary, backup, replicator=None), 1)


class TestServeSync(SyncTestBase):
    """Rules on the primary side."""

    def test_mark_alive_with_right_address(self):
        rep = FakeReplicator([(HOST, BACKUP_PORT)])
        srv = self.start(primary_handler(Store(), rep))
        pull_sync(HOST, srv.port, BACKUP_PORT, Store())
        # Not the source port of the connection but the listening port in the SYNC line
        self.assertEqual(rep.calls, [(HOST, BACKUP_PORT)])
        self.assertEqual(rep.status()[(HOST, BACKUP_PORT)], "alive")

    def test_order_mark_alive_then_snapshot(self):
        events = []
        rep = FakeReplicator([(HOST, BACKUP_PORT)], events)
        srv = self.start(primary_handler(SpyStore(events), rep))
        pull_sync(HOST, srv.port, BACKUP_PORT, Store())
        self.assertEqual(events, ["mark_alive", "snapshot"])

    def test_unknown_backup_warning(self):
        logging.disable(logging.NOTSET)
        rep = FakeReplicator([(HOST, 6000)])          # BACKUP_PORT is not in the list
        srv = self.start(primary_handler(Store(), rep))
        with self.assertLogs("sync", level="WARNING") as cm:
            pull_sync(HOST, srv.port, BACKUP_PORT, Store())
        self.assertTrue(any("--peers" in m for m in cm.output))

    def test_return_value(self):
        primary = Store()
        for i in range(5):
            primary.set(f"k{i}", "v")
        a, b = socket.socketpair()
        try:
            self.assertEqual(serve_sync(a, primary, None, HOST, BACKUP_PORT), 5)
        finally:
            a.close()
            b.close()


class TestPullSyncErrors(SyncTestBase):
    """The backup side must never raise."""

    def test_primary_down(self):
        # Linux reports a refused connection at once; Windows retries a few times and reports
        # it after ~2 s. So the check is not "returns at once" but "returns 0 without an
        # exception, within the timeout".
        timeout = 1.0
        t0 = time.monotonic()
        self.assertEqual(pull_sync(HOST, free_port(), BACKUP_PORT, Store(), timeout=timeout), 0)
        self.assertLess(time.monotonic() - t0, timeout + 1.0)

    def test_primary_does_not_know_sync(self):
        # E.g. server.py has no SYNC wiring yet: the server returns ERR UNKNOWN
        srv = self.start(scripted_handler(["ERR UNKNOWN"]))
        backup = Store()
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, backup), 0)
        self.assertEqual(backup.count(), 0)

    def test_disconnect_before_end(self):
        srv = self.start(scripted_handler(["ENTRY 1 a x", "ENTRY 2 b y"], close_early=True))
        backup = Store()
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, backup), 2)
        self.assertEqual(backup.get("b"), "y")        # what arrived stays applied

    def test_broken_line_is_skipped(self):
        lines = ["ENTRY 1 a x", "ENTRY abc b y", "ENTRY 3 this_key_17_chars z", "BROKEN", "ENTRY 4 d w", "END"]
        srv = self.start(scripted_handler(lines))
        backup = Store()
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, backup), 2)
        self.assertEqual(backup.get("a"), "x")
        self.assertEqual(backup.get("d"), "w")
        self.assertEqual(backup.count(), 2)

    def test_primary_not_answering(self):
        def quiet(conn, addr):
            time.sleep(1.0)                           # wait without sending anything
        srv = self.start(quiet)
        t0 = time.monotonic()
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, Store(), timeout=0.3), 0)
        self.assertLess(time.monotonic() - t0, 1.0)

    def test_backup_full(self):
        # The backup has 256 keys that are not on the primary: the new keys get ERR FULL, no exception
        backup = Store()
        for i in range(MAX_KEYS):
            backup.apply_replicated(f"old{i}", "v", 1)
        srv = self.start(scripted_handler(["ENTRY 5 new x", "END"]))
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, backup), 0)
        self.assertIsNone(backup.get("new"))


def store_with(entries):
    """A Store containing [(key, value, seq), ...] (the peer's store)."""
    s = Store()
    for key, value, seq in entries:
        s.apply_replicated(key, value, seq)
    return s


class TestServeSyncWant(SyncTestBase):
    """Level 4: serve_sync only sends the keys of the requesting server."""

    def test_want_sends_only_selected(self):
        peer = store_with([("a1", "x", 1), ("b1", "y", 2), ("a2", "z", 3)])
        srv = self.start(primary_handler(peer, None, want=lambda key: key.startswith("a")))
        mine = Store()
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, mine), 2)   # END arrived, 2 records
        self.assertEqual(mine.get("a1"), "x")
        self.assertEqual(mine.get("a2"), "z")
        self.assertIsNone(mine.get("b1"))
        self.assertEqual(mine.count(), 2)

    def test_want_selecting_none_sends_only_end(self):
        peer = store_with([("a", "x", 1)])
        srv = self.start(primary_handler(peer, None, want=lambda key: False))
        mine = Store()
        self.assertEqual(pull_sync(HOST, srv.port, BACKUP_PORT, mine), 0)
        self.assertEqual(mine.count(), 0)

    def test_want_mark_alive_then_snapshot(self):
        # The filter must not break the order rule
        events = []
        peer = SpyStore(events)
        rep = FakeReplicator([(HOST, BACKUP_PORT)], events)
        srv = self.start(primary_handler(peer, rep, want=lambda key: True))
        pull_sync(HOST, srv.port, BACKUP_PORT, Store())
        self.assertEqual(events, ["mark_alive", "snapshot"])

    def test_want_return_value_is_number_sent(self):
        peer = store_with([(f"k{i}", "v", i + 1) for i in range(10)])
        rep = FakeReplicator([])
        conn_a, conn_b = socket.socketpair()
        try:
            sent = serve_sync(conn_a, peer, rep, HOST, BACKUP_PORT, want=lambda key: key in ("k1", "k7"))
        finally:
            conn_a.close()
            conn_b.close()
        self.assertEqual(sent, 2)


class TestRecoverFromPeers(SyncTestBase):
    """Level 4: a restarting server recovers from all other servers."""

    def peer(self, entries, want=None):
        srv = self.start(primary_handler(store_with(entries), None, want=want))
        return (HOST, srv.port)

    def test_merged_from_two_peers(self):
        p1 = self.peer([("a", "1", 1), ("b", "2", 2)])
        p2 = self.peer([("c", "3", 1)])
        mine = Store()
        result = recover_from_peers([p1, p2], BACKUP_PORT, mine)
        self.assertEqual(result, {p1: 2, p2: 1})
        self.assertEqual({k: mine.get(k) for k in "abc"}, {"a": "1", "b": "2", "c": "3"})

    def test_same_key_larger_seq_wins(self):
        # The same key on two peers with different values: whichever peer answers first, the newer one stays
        for old_first in (True, False):
            with self.subTest(old_first=old_first):
                old = [("k", "old", 17)]
                new = [("k", "new", 34)]
                peers = [self.peer(old), self.peer(new)] if old_first else [self.peer(new), self.peer(old)]
                mine = Store()
                recover_from_peers(peers, BACKUP_PORT, mine)
                self.assertEqual(mine.get("k"), "new")
                self.assertEqual(mine.count(), 1)

    def test_dead_peer_is_skipped(self):
        p1 = self.peer([("a", "1", 1)])
        dead = (HOST, free_port())
        mine = Store()
        result = recover_from_peers([dead, p1], BACKUP_PORT, mine, timeout=1.0)
        self.assertIsNone(result[dead])           # unreachable: None (not 0)
        self.assertEqual(result[p1], 1)
        self.assertEqual(mine.get("a"), "1")

    def test_empty_peer_zero_dead_peer_none(self):
        # "There were no keys of mine" (0) and "the peer was down" (None) must be distinguishable
        empty = self.peer([])
        dead = (HOST, free_port())
        result = recover_from_peers([empty, dead], BACKUP_PORT, Store(), timeout=1.0)
        self.assertEqual(result[empty], 0)
        self.assertIsNone(result[dead])

    def test_all_down_no_exception(self):
        dead = [(HOST, free_port()), (HOST, free_port())]
        mine = Store()
        result = recover_from_peers(dead, BACKUP_PORT, mine, timeout=1.0)
        self.assertEqual(result, {dead[0]: None, dead[1]: None})
        self.assertEqual(mine.count(), 0)

    def test_peer_list_empty(self):
        # A single-server cluster: nobody to ask
        self.assertEqual(recover_from_peers([], BACKUP_PORT, Store()), {})

    def test_peers_are_asked_in_parallel(self):
        # Two slow peers (each waits 0.5 s, then answers): asked one after another ~1 s,
        # asked in parallel ~0.5 s. This is what saves ~2 s per dead peer on Windows.
        def slow(entries):
            store = store_with(entries)
            inner = primary_handler(store, None)
            def handler(conn, addr):
                time.sleep(0.5)
                inner(conn, addr)
            srv = self.start(handler)
            return (HOST, srv.port)
        peers = [slow([("a", "1", 1)]), slow([("b", "2", 1)])]
        t0 = time.monotonic()
        result = recover_from_peers(peers, BACKUP_PORT, Store())
        elapsed = time.monotonic() - t0
        self.assertEqual(sorted(result.values()), [1, 1])
        self.assertLess(elapsed, 0.9)

    def test_peer_knows_our_listening_port(self):
        # Every peer recognizes the requester by the port in the SYNC line (want will use it)
        seen = []
        def handler(conn, addr):
            reader = conn.makefile("r", encoding=ENCODING, newline="\n")
            req = parse_line(read_line(reader))
            seen.append(req.port)
            conn.sendall(encode_line("END"))
        srv = self.start(handler)
        recover_from_peers([(HOST, srv.port)], 5123, Store())
        self.assertEqual(seen, [5123])


if __name__ == "__main__":
    unittest.main()
