"""
Replication of writes to other servers (REPL messages).

Level 2: the primary calls replicate(seq, key, value) after every successful SET;
every backup that is "alive" receives the REPL.
Level 4: the server that accepted a write calls replicate(..., targets=[other owner]);
only the key's other owner receives it, and the result tells the caller what happened.

A server that cannot be reached becomes "behind" and is skipped until it asks for a
SYNC (mark_alive).
"""

import logging
import threading

from client.client import KVClient, KVError
from common.protocol import ERR_FULL, RESP_OK, format_repl

log = logging.getLogger("replication")

TIMEOUT = 1.0   # seconds; a backup that does not answer within this time is marked behind

# Results of replicate(), per target
OK, FULL, DOWN, SKIPPED = "ok", "full", "down", "skipped"


class Replicator:
    """Sends every write of the primary to its backups (REPL messages)."""

    def __init__(self, peers):
        # peers: list of (host, port) tuples, e.g. [("127.0.0.1", 5001), ("127.0.0.1", 5002)]
        self._status_lock = threading.Lock()     # protects the "status" fields below
        self._peers = {}                         # (host, port) -> {"client": ..., "lock": ..., "status": ...}

        for host, port in peers:
            self._peers[(host, port)] = {
                "client": KVClient(host, port, timeout=TIMEOUT),   # connects lazily, on the first send
                "lock": threading.Lock(),                          # one request/response at a time per backup
                "status": "alive",
                # Generation: incremented by every mark_alive(). A failed REPL may only mark
                # the backup behind if no mark_alive() happened since the REPL started;
                # otherwise a stale failure would overwrite the newer "alive" (see _mark_behind).
                "generation": 0,
            }

    def status(self):
        """Return {(host, port): "alive" | "behind"} for all backups."""
        with self._status_lock:
            result = {}
            for addr, peer in self._peers.items():
                result[addr] = peer["status"]
            return result

    def replicate(self, seq, key, value, targets=None):
        """Send REPL to the targets (default: every peer). Never raises.

        targets   list of (host, port); None = all peers (Level 2 behaviour)
        returns   {(host, port): "ok" | "full" | "down" | "skipped"}
                    ok       the target applied the write (or already had it)
                    full     the target answered ERR FULL: the key is new there and it is full
                    down     unreachable, timed out, or an unexpected answer; marked behind
                    skipped  the target was already "behind", so it was not tried

        "full": in Level 2 (targets=None) a full backup has diverged from the primary, so it
        is marked behind, as before. In Level 4 (targets given) the caller rolls the write
        back (remove_if_seq), so both copies stay equal and the target stays "alive".

        Level 2 callers ignore the return value; their behaviour is unchanged.
        Must be called AFTER the store lock was released: this does network I/O.
        """
        line = format_repl(seq, key, value)
        level4 = targets is not None
        addrs = list(self._peers) if targets is None else list(targets)
        results = {}

        for addr in addrs:
            peer = self._peers.get(addr)
            if peer is None:
                # Not one of our peers: we cannot store the copy there
                log.warning("replicate: %s:%s is not a known peer", addr[0], addr[1])
                results[addr] = DOWN
                continue

            # Read the status under the status lock, then release it before any network I/O
            with self._status_lock:
                alive = peer["status"] == "alive"
                generation = peer["generation"]
            if not alive:
                results[addr] = SKIPPED             # behind: skip, do not even try
                continue

            with peer["lock"]:                      # one request/response at a time on this connection
                try:
                    response = peer["client"].send_command(line)
                except KVError as e:
                    # Unreachable or no answer within the timeout
                    log.warning("backup %s:%s unreachable (%s): marked behind", addr[0], addr[1], e)
                    self._mark_behind(addr, generation)
                    results[addr] = DOWN
                    continue
                except Exception:
                    # replicate() must never raise: a backup problem must not break the client's SET
                    log.exception("unexpected error while replicating to %s:%s", addr[0], addr[1])
                    self._mark_behind(addr, generation)
                    results[addr] = DOWN
                    continue

            if response == RESP_OK:
                results[addr] = OK
            elif response == ERR_FULL:
                results[addr] = FULL
                if not level4:
                    # Level 2: the primary keeps the write, so this backup now lacks it
                    log.warning("backup %s:%s answered %r to REPL: marked behind", addr[0], addr[1], response)
                    self._mark_behind(addr, generation)
            else:
                # Any other answer means the write was not applied: treat the target as diverged
                log.warning("backup %s:%s answered %r to REPL: marked behind", addr[0], addr[1], response)
                self._mark_behind(addr, generation)
                results[addr] = DOWN

        return results

    def mark_alive(self, host, port):
        """Make a backup "alive" again so it receives REPL (called when it starts a SYNC)."""
        addr = (host, port)
        with self._status_lock:
            if addr not in self._peers:
                return                      # unknown backup: ignore instead of crashing
            self._peers[addr]["status"] = "alive"
            self._peers[addr]["generation"] += 1

    def close(self):
        """Close the connections to all backups (server shutdown, end of a test)."""
        for peer in self._peers.values():
            with peer["lock"]:              # wait for a REPL that is still in flight
                peer["client"].close()

    def _mark_behind(self, addr, generation):
        """Set a backup to "behind"; it gets no more REPL until mark_alive() is called.

        generation is the value read when the failed REPL started. If mark_alive() was
        called in the meantime (the backup restarted and began a SYNC), the failure is
        stale and is ignored: the write it carried is already in the SYNC snapshot,
        because the snapshot is taken after mark_alive().
        """
        with self._status_lock:
            peer = self._peers[addr]
            if peer["generation"] != generation:
                log.info("backup %s:%s: stale failure ignored (SYNC started meanwhile)", addr[0], addr[1])
                return
            peer["status"] = "behind"