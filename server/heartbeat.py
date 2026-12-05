"""
Failure detection with heartbeats (Level 5).

Every server sends PING to every other server at a fixed interval. A peer that leaves
`misses` PINGs in a row unanswered is considered "down"; a single answer makes it "up" again.

This is a failure DETECTOR, not a proof of failure: a peer that is only slow (overloaded,
paused) looks exactly like a crashed one. interval * misses trades detection speed against
false alarms. With the defaults (0.5 s, 3 misses, 0.3 s timeout) a crashed peer is noticed
after about 1.0-1.8 s.

Each peer gets its own thread, so a slow or dead peer never delays the PINGs to the others.
The PING connection is kept open between rounds; after an error it is closed and the next
round reconnects. The connect timeout is short (0.3 s) on purpose: on Windows a connection
to a closed port is refused only after about 2 s, which would stretch every miss.

The detector does not decide anything. It only reports changes (on_change); in Level 5 the
leader turns them into a new view (server/repair.py).
"""

import logging
import threading
import time

from client.client import KVClient, KVError

from common.protocol import RESP_PONG, format_ping

log = logging.getLogger("heartbeat")


class FailureDetector:
    """Watches a set of peers with periodic PINGs and reports when one goes down or comes back.

    my_port    the port this server listens on; sent with every PING ("PING <my_port>")
    peers      list of (host, port) of the OTHER servers
    on_change  function(peer, up) called only when a peer's state CHANGES
               (peer is the (host, port) tuple, up is True or False)
    interval   seconds between two PINGs to the same peer
    misses     unanswered PINGs in a row before a peer counts as down
    timeout    seconds to connect and to wait for PONG
    """

    def __init__(self, my_port, peers, on_change, interval=0.5, misses=3, timeout=0.3):
        if interval <= 0 or timeout <= 0 or misses < 1:
            raise ValueError("interval and timeout must be > 0, misses >= 1")
        self.my_port = my_port
        self.peers = [tuple(p) for p in peers]
        self.on_change = on_change
        self.interval = interval
        self.misses = misses
        self.timeout = timeout
        self._lock = threading.Lock()                       # protects the three dicts below
        # At start every peer counts as up: otherwise each server would see all others as down
        # for the first rounds and the leader would announce a needless view change.
        self._up = {p: True for p in self.peers}
        self._missed = {p: 0 for p in self.peers}           # unanswered PINGs in a row
        self._changed = {p: None for p in self.peers}       # time of the last state change
        self._clients = {p: KVClient(p[0], p[1], timeout=timeout) for p in self.peers}
        self._stop = threading.Event()
        self._threads = []

    # --- public interface (plan section 3.4) -------------------------------------------------

    def start(self):
        """Start one PING thread per peer. Calling start twice is a mistake."""
        if self._threads:
            raise RuntimeError("FailureDetector already started")
        for peer in self.peers:
            t = threading.Thread(target=self._run, args=(peer,), daemon=True,
                                 name=f"heartbeat-{peer[1]}")
            t.start()
            self._threads.append(t)

    def stop(self):
        """Stop all PING threads and close their connections (returns within about one timeout)."""
        self._stop.set()
        for t in self._threads:
            t.join(timeout=self.interval + 2 * self.timeout + 1.0)
        for client in self._clients.values():
            client.close()

    def alive(self):
        """Peers that currently count as up (this server itself is not included)."""
        with self._lock:
            return {p for p, up in self._up.items() if up}

    def last_change(self, peer):
        """time.time() of the peer's last up/down change, or None if it never changed."""
        with self._lock:
            return self._changed.get(tuple(peer))

    # --- internals ---------------------------------------------------------------------------

    def _run(self, peer):
        """PING loop of one peer: ping, record, wait for the rest of the interval."""
        while not self._stop.is_set():
            started = time.monotonic()
            ok = self._ping(peer)
            if self._stop.is_set():
                break
            self._record(peer, ok)
            # Keep a steady rhythm: a PING that took 0.3 s is followed by a 0.2 s pause
            self._stop.wait(max(0.0, self.interval - (time.monotonic() - started)))

    def _ping(self, peer):
        """One PING. True only for the answer PONG; any error or other answer is a miss.

        A Level 4 server answers PING with ERR UNKNOWN: that counts as a miss, because such a
        server takes no part in self-healing.
        """
        client = self._clients[peer]
        try:
            return client.send_command(format_ping(self.my_port)) == RESP_PONG
        except (KVError, OSError):
            client.close()                  # reconnect on the next round
            return False

    def _record(self, peer, ok):
        """Update the counters after one PING; call on_change outside the lock if the state flipped."""
        changed_to = None
        with self._lock:
            if ok:
                self._missed[peer] = 0
                if not self._up[peer]:
                    self._up[peer] = True
                    changed_to = True
            else:
                self._missed[peer] += 1
                if self._up[peer] and self._missed[peer] >= self.misses:
                    self._up[peer] = False
                    changed_to = False
            if changed_to is not None:
                self._changed[peer] = time.time()
        if changed_to is not None:
            log.info("failure detector: %s:%s %s (t=%.3f)", peer[0], peer[1],
                     "up" if changed_to else "down", self._changed[peer])
            try:
                self.on_change(peer, changed_to)
            except Exception:               # a faulty callback must not stop the heartbeat
                log.exception("on_change(%s, %s) failed", peer, changed_to)