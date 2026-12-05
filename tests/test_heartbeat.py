"""Unit tests for server/heartbeat.py (Level 5, failure detector).

Two kinds of tests:
- TestZaehlung drives _record() by hand: the counting rules without threads or timing.
- The other classes use fake peers: small in-process TCP servers that answer PING with PONG,
  stay silent, answer something else, or are switched off. The intervals are short
  (0.05-0.1 s) so the whole file runs in a few seconds; the time bounds are generous
  because CI machines (and Windows) schedule threads unevenly.

Run (from the repository root):
    python -m unittest tests.test_heartbeat -v
"""

import socket
import threading
import time
import unittest

from server.heartbeat import FailureDetector

HOST = "127.0.0.1"
INTERVAL = 0.1
TIMEOUT = 0.05


class FakePeer:
    """A peer that answers every line with `answer` (None = read the line, never answer).

    off() closes the listening socket and every open connection: like a crashed process.
    on() listens again on the SAME port: like a restarted process.
    """

    def __init__(self, answer="PONG"):
        self.answer = answer
        self.lines = []
        self._lock = threading.Lock()
        self._conns = []
        self.port = None
        self._srv = None
        self.on()

    def on(self):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((HOST, self.port or 0))
        srv.listen()
        srv.settimeout(0.05)
        self.port = srv.getsockname()[1]
        self.addr = (HOST, self.port)
        self._srv = srv
        self._running = True
        threading.Thread(target=self._accept_loop, args=(srv,), daemon=True).start()

    def off(self):
        self._running = False
        self._srv.close()
        with self._lock:
            conns, self._conns = self._conns, []
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            c.close()

    def _accept_loop(self, srv):
        while self._running:
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            with self._lock:
                self._conns.append(conn)
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            reader = conn.makefile("r", encoding="utf-8", newline="\n")
            for line in reader:
                with self._lock:
                    self.lines.append(line.rstrip("\n"))
                if self.answer is not None:
                    conn.sendall((self.answer + "\n").encode("utf-8"))
        except OSError:
            pass
        finally:
            conn.close()


class Recorder:
    """on_change callback that remembers every call with its time."""

    def __init__(self):
        self.calls = []
        self._lock = threading.Lock()

    def __call__(self, peer, up):
        with self._lock:
            self.calls.append((peer, up, time.monotonic()))

    def wait_for(self, count, limit=5.0):
        end = time.monotonic() + limit
        while time.monotonic() < end:
            with self._lock:
                if len(self.calls) >= count:
                    return True
            time.sleep(0.01)
        return False


def make_detector(peers, rec, my_port=4999, misses=3):
    det = FailureDetector(my_port, [p.addr for p in peers], rec, interval=INTERVAL,
                          misses=misses, timeout=TIMEOUT)
    return det


class TestZaehlung(unittest.TestCase):
    """The counting rules, driven by hand (no threads, no network)."""

    def setUp(self):
        self.rec = Recorder()
        self.peer = (HOST, 6001)
        self.det = FailureDetector(5000, [self.peer], self.rec)

    def test_anfangs_alle_up(self):
        det = FailureDetector(5000, [(HOST, 6001), (HOST, 6002)], self.rec)
        self.assertEqual(det.alive(), {(HOST, 6001), (HOST, 6002)})
        self.assertIsNone(det.last_change((HOST, 6001)))

    def test_drei_fehlschlaege_down_genau_einmal(self):
        self.det._record(self.peer, False)
        self.det._record(self.peer, False)
        self.assertEqual(self.rec.calls, [])                  # 2 misses: still up
        self.det._record(self.peer, False)
        self.assertEqual([(p, up) for p, up, _ in self.rec.calls], [(self.peer, False)])
        for _ in range(5):                                    # further misses: no new call
            self.det._record(self.peer, False)
        self.assertEqual(len(self.rec.calls), 1)
        self.assertEqual(self.det.alive(), set())
        self.assertIsNotNone(self.det.last_change(self.peer))

    def test_eine_antwort_setzt_zaehler_zurueck(self):
        for _ in range(2):
            self.det._record(self.peer, False)
        self.det._record(self.peer, True)                     # counter back to 0
        for _ in range(2):
            self.det._record(self.peer, False)
        self.assertEqual(self.rec.calls, [])
        self.assertEqual(self.det.alive(), {self.peer})

    def test_wieder_up_genau_einmal(self):
        for _ in range(3):
            self.det._record(self.peer, False)
        self.det._record(self.peer, True)
        self.det._record(self.peer, True)
        self.assertEqual([up for _, up, _ in self.rec.calls], [False, True])
        self.assertEqual(self.det.alive(), {self.peer})

    def test_misses_einstellbar(self):
        det = FailureDetector(5000, [self.peer], self.rec, misses=1)
        det._record(self.peer, False)
        self.assertEqual([up for _, up, _ in self.rec.calls], [False])

    def test_fehlerhafter_callback_stoert_nicht(self):
        def boom(peer, up):
            raise RuntimeError("callback failed")
        det = FailureDetector(5000, [self.peer], boom)
        with self.assertLogs("heartbeat", level="ERROR"):
            for _ in range(3):
                det._record(self.peer, False)
        self.assertEqual(det.alive(), set())                  # the state change still happened

    def test_ungueltige_parameter(self):
        for kwargs in ({"interval": 0}, {"timeout": 0}, {"misses": 0}):
            with self.assertRaises(ValueError):
                FailureDetector(5000, [self.peer], self.rec, **kwargs)


class TestMitEchtenVerbindungen(unittest.TestCase):
    """Real threads and sockets against fake peers."""

    def start(self, peers, **kwargs):
        rec = Recorder()
        det = make_detector(peers, rec, **kwargs)
        det.start()
        self.addCleanup(det.stop)
        for p in peers:
            self.addCleanup(p.off)
        return det, rec

    def test_antwortender_peer_bleibt_up(self):
        peer = FakePeer()
        det, rec = self.start([peer])
        time.sleep(20 * INTERVAL)
        self.assertEqual(rec.calls, [])
        self.assertEqual(det.alive(), {peer.addr})
        with peer._lock:
            lines = list(peer.lines)
        self.assertGreaterEqual(len(lines), 10)               # it really PINGed, about every interval
        self.assertEqual(set(lines), {"PING 4999"})           # format: PING <my_port>

    def test_schweigender_peer_wird_down(self):
        peer = FakePeer()
        det, rec = self.start([peer])
        time.sleep(3 * INTERVAL)
        silent_since = time.monotonic()
        peer.answer = None                                    # reads the PING, never answers
        self.assertTrue(rec.wait_for(1))
        took = rec.calls[0][2] - silent_since
        # 3 misses: at least 2 full intervals, at most 3 intervals + the last timeout (+ slack)
        self.assertGreaterEqual(took, 2 * INTERVAL - 0.02)
        self.assertLessEqual(took, 4 * INTERVAL + TIMEOUT + 0.2)
        self.assertEqual([(p, up) for p, up, _ in rec.calls], [(peer.addr, False)])
        time.sleep(5 * INTERVAL)
        self.assertEqual(len(rec.calls), 1)                   # on_change only on a CHANGE

    def test_abgestuerzter_peer_wird_down_und_wieder_up(self):
        peer = FakePeer()
        det, rec = self.start([peer])
        time.sleep(3 * INTERVAL)
        peer.off()                                            # crash: port closed
        self.assertTrue(rec.wait_for(1))
        self.assertEqual(det.alive(), set())
        peer.on()                                             # restart on the same port
        self.assertTrue(rec.wait_for(2))
        self.assertEqual([up for _, up, _ in rec.calls], [False, True])
        self.assertEqual(det.alive(), {peer.addr})
        time.sleep(5 * INTERVAL)
        self.assertEqual(len(rec.calls), 2)

    def test_andere_antwort_zaehlt_als_fehlschlag(self):
        peer = FakePeer(answer="ERR UNKNOWN")                 # a Level 4 server answers PING like this
        det, rec = self.start([peer])
        self.assertTrue(rec.wait_for(1))
        self.assertEqual(rec.calls[0][1], False)

    def test_peers_unabhaengig(self):
        good, silent = FakePeer(), FakePeer(answer=None)
        det, rec = self.start([good, silent])
        self.assertTrue(rec.wait_for(1))
        time.sleep(5 * INTERVAL)
        self.assertEqual([(p, up) for p, up, _ in rec.calls], [(silent.addr, False)])
        self.assertEqual(det.alive(), {good.addr})
        with good._lock:
            pings = len(good.lines)
        # the silent peer's timeouts did not slow down the PINGs to the good one
        self.assertGreaterEqual(pings, 6)

    def test_stop_beendet_threads(self):
        peer = FakePeer()
        self.addCleanup(peer.off)
        det = make_detector([peer], Recorder())
        det.start()
        time.sleep(2 * INTERVAL)
        started = time.monotonic()
        det.stop()
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertFalse(any(t.is_alive() for t in det._threads))
        with self.assertRaises(RuntimeError):
            det.start()


if __name__ == "__main__":
    unittest.main()