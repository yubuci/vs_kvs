"""
Level 5: view management, self-repair (push) and rejoin. See plan 3.1 and 3.6, docs/protokol.md 1.4.

The "view" is the set of servers that currently count as alive. Only the leader decides it
(propose); every server applies the leader's decision (handle_view). Ownership follows the view:

    owners(key) = make_owners(mode, servers in the view, min(replicas, len(view)), vnodes)

So when a server drops out of the view, its keys move to the next server on the ring
(consistent hashing: only ITS keys move), and when it comes back they move back.

Three things happen when a new view arrives:

1. Apply it (under the lock): new view_id, new members, new ownership function. From this
   moment on WRONG_NODE, the Level 4 write path and the SYNC filter (want) all use the new view.
2. Repair (push), in a background worker: for every key in our own store, compute the owners in
   the old and in the new view. Every NEW owner (not an owner before, not us) gets a REPL with the
   key's stored seq. If two old owners both send the same key, apply_replicated keeps the larger
   seq, so the duplicate is harmless and no central "who repairs what" list is needed.
3. Rejoin, only on the server that comes back: SYNCING, recover_from_peers, READY (the Level 4
   recovery, reused). The leader sends the new view to the others first and to the returning
   server last, so when it asks for SYNC the others already compute `want` with the new view.

Why a worker thread: handle_view runs in the connection thread of the leader's VIEW request.
Repair is network I/O (one REPL per key, up to 1 s per unreachable target). If it ran inline,
the leader would wait for it before it can send the VIEW to the next server.

Why the short pause before the repair (SETTLE): the leader sends the VIEW to the members one after
another. If server A pushed a key to B before B applied the new view, B would still use the old
ownership, answer ERR WRONG_NODE, and A's Replicator would mark B "behind". A few hundred ms are
plenty on one machine; a REPL that still fails is retried (see _repair).

Thread safety: the view is replaced as one tuple (view_id, members, owners_fn) under self._lock.
owners() reads that tuple without the lock: reading one attribute is atomic in CPython, and the
tuple itself never changes, so a reader sees either the old view or the new one, never a mix.
"""

import logging
import queue
import threading
import time

from client.client import KVClient, KVError
from common.protocol import ERR_UNKNOWN, RESP_OK, format_stale, format_view
from common.ring import make_owners
from server.replication import FULL, OK
from server.sync import recover_from_peers

log = logging.getLogger("repair")

SEND_TIMEOUT = 1.0      # s; how long the leader waits for one VIEW answer
SETTLE = 0.2            # s; pause before the repair push (all members have the view by then)
RETRY_ROUNDS = 2        # REPLs that failed are tried again this many times ...
RETRY_PAUSE = 0.3       # ... with this pause in between
TERM_FACTOR = 1000      # view_id = term * 1000 + counter (plan 3.1)


def tcp_send(addr, line, timeout=SEND_TIMEOUT):
    """Default transport for VIEW: one line, one answer; None if unreachable. Never raises."""
    host, port = addr
    try:
        with KVClient(host, port, timeout=timeout) as client:
            return client.send_command(line)
    except KVError:
        return None


class ViewManager:
    """Membership (view), ownership by view, repair after a change, rejoin after a restart."""

    def __init__(self, node, my_port, all_ports, mode, vnodes, replicator,
                 send=None, recover=recover_from_peers, settle=SETTLE, retry_pause=RETRY_PAUSE):
        """
        node        the server's Node; node.owners must still be the Level 4 ownership here
                    (SelfHealing creates us before it replaces node.owners with our owners)
        my_port     this server's port
        all_ports   ports of ALL servers in the cluster file, including this one
        mode/vnodes placement, exactly as in the cluster file
        replicator  the server's Replicator (repair sends REPL through it)
        send        function(addr, line) -> answer | None; default tcp_send (tests: a fake)
        recover     function(peers, my_port, store) -> results; default recover_from_peers
        settle      pause before a repair starts; retry_pause between retry rounds
        """
        self._node = node
        self._me = my_port
        self._mode = mode
        self._vnodes = vnodes
        self._replicator = replicator
        self._send = send or tcp_send
        self._recover = recover
        self._settle = settle
        self._retry_pause = retry_pause

        # node_id <-> port <-> (host, port). node.addrs is in the order of the cluster file;
        # that order matters for "modn" placement, so view node lists keep it.
        self._addr_of = dict(node.addrs)                          # node_id -> (host, port)
        port_to_id = {port: nid for nid, (_host, port) in self._addr_of.items()}
        missing = [p for p in all_ports if p not in port_to_id]
        if missing or my_port not in port_to_id:
            raise ValueError(f"ports without an address in the cluster file: {missing or [my_port]}")
        self._id_of = {p: port_to_id[p] for p in all_ports}       # port -> node_id
        self._file_order = [nid for nid, (_host, port) in self._addr_of.items() if port in self._id_of]
        self._all = tuple(sorted(all_ports))

        # The Level 4 ownership is the ownership of the full view. Kept as it is (not rebuilt), so
        # with all servers alive Level 5 places every key exactly like Level 4 (and like the client).
        self._level4 = node.owners
        self._replicas = len(self._level4("probe"))               # N from the cluster file (2)
        self._owner_cache = {self._all: self._level4}

        self._lock = threading.Lock()                             # serialises view changes
        self._current = (0, self._all, self._level4)              # (view_id, members, owners_fn)

        self._tasks = queue.Queue()                               # repairs, in view order
        self._worker = None
        self._worker_lock = threading.Lock()
        self.last_repair = None                                   # stats of the last repair (tests, logs)

    # ------------------------------------------------------------------ queries

    def owners(self, key):
        """The key's owners in the current view (node_ids). server.py uses it for every request."""
        return self._current[2](key)

    def view(self):
        """(view_id, ports) of the current view, for LEADER answers, tests and measurements."""
        view_id, members, _ = self._current
        return view_id, list(members)

    # ------------------------------------------------------------------ VIEW from the leader

    def handle_view(self, req):
        """Answer a VIEW request (protocol 1.4): OK, ERR STALE <current id>, or ERR UNKNOWN.

        - older view_id: ERR STALE, nothing changes (a delayed message of an old leader)
        - same view_id, same members: OK, nothing changes (the leader sent it twice)
        - same view_id, other members: ERR STALE (cannot happen with one leader per term)
        - newer view_id: apply it, start the repair (and the rejoin, if we are coming back)
        """
        members = tuple(sorted(req.members))
        if any(p not in self._id_of for p in members):
            return ERR_UNKNOWN                    # a port that is not in our cluster file
        with self._lock:
            view_id, current_members, _ = self._current
            if req.view_id < view_id or (req.view_id == view_id and members != current_members):
                return format_stale(view_id)
            if req.view_id == view_id:
                return RESP_OK
            old = self._apply_locked(req.view_id, members)
        self._after_change(old, (req.view_id, members))
        return RESP_OK

    # ------------------------------------------------------------------ leader only

    def propose(self, alive_ports, term):
        """Leader: announce a new view if the alive servers differ from the current view.

        alive_ports  the FailureDetector's "up" peers plus this server
        Returns {port: answer or None} for every member the VIEW was sent to ({} if none).

        Order (plan 3.1): first the servers that were already members, last the ones that are
        joining. A joining server starts its recovery as soon as it sees the view; by then the
        others must already answer its SYNC with the new view.

        Nothing is announced when the members did not change. Exception: a NEW leader (higher
        term than the current view_id) re-announces the same members once with a fresh view_id,
        so a server that missed the old leader's last VIEW catches up. The initial view (id 0,
        every server) is never re-announced: every server starts with it anyway.
        """
        members = tuple(sorted({p for p in alive_ports if p in self._id_of} | {self._me}))
        with self._lock:
            view_id, current_members, _ = self._current
            if members == current_members and (view_id == 0 or view_id // TERM_FACTOR >= term):
                return {}
            new_id = max(term * TERM_FACTOR, view_id) + 1     # only ever grows
            old = self._apply_locked(new_id, members)
        self._after_change(old, (new_id, members))

        old_members = old[1]
        line = format_view(new_id, members)
        others = [p for p in members if p != self._me]
        order = [p for p in others if p in old_members] + [p for p in others if p not in old_members]
        results = {}
        for port in order:
            answer = self._send(self._addr_of[self._id_of[port]], line)
            results[port] = answer
            if answer != RESP_OK:
                log.warning("VIEW %s -> %s: %r", new_id, port, answer)
        return results

    # ------------------------------------------------------------------ repair

    def repair_push(self, old_view, new_view):
        """Send every key of our store to its owners that are new in new_view (one pass).

        old_view / new_view: lists of ports. Never sends to ourselves, never to an owner that
        already was one in old_view (it has the key). Uses the stored seq, so the receiver keeps
        whichever copy is newer.
        Returns {"sent": n, "full": n, "down": n}: ok / ERR FULL / unreachable (or skipped).
        """
        stats, _failed = self._push(self._plan(old_view, new_view))
        return stats

    def _plan(self, old_view, new_view):
        """List of (seq, key, value, addr): every REPL that new_view needs from us."""
        old_owners = self._owners_for(tuple(sorted(old_view)))
        new_owners = self._owners_for(tuple(sorted(new_view)))
        me = self._node.self_id
        items = []
        for seq, key, value in self._node.store.snapshot():      # a copy; no lock held while sending
            had = old_owners(key)
            for owner in new_owners(key):
                if owner != me and owner not in had:
                    items.append((seq, key, value, self._addr_of[owner]))
        return items

    def _push(self, items):
        """Send the REPLs. Returns (stats, failed items). ERR FULL is counted, not retried."""
        stats = {"sent": 0, "full": 0, "down": 0}
        failed = []
        for seq, key, value, addr in items:
            result = self._replicator.replicate(seq, key, value, targets=[addr]).get(addr)
            if result == OK:
                stats["sent"] += 1
            elif result == FULL:
                stats["full"] += 1            # the target is full: the key stays on one copy
            else:
                stats["down"] += 1            # down, or skipped because the target is "behind"
                failed.append((seq, key, value, addr))
        return stats, failed

    def _repair(self, old_members, new_members):
        """repair_push with retries: a target that is still in the view gets the failed REPLs again.

        A failed REPL marks the target "behind" in the Replicator, and a behind target is skipped
        (also by the normal Level 4 writes). The leader still lists it as alive, so we mark it
        alive again before each retry. A target that really is down costs one timeout per round.
        """
        stats, failed = self._push(self._plan(old_members, new_members))
        for _ in range(RETRY_ROUNDS):
            if not failed:
                break
            time.sleep(self._retry_pause)
            _view_id, members, _ = self._current
            alive = {self._addr_of[self._id_of[p]] for p in members}
            failed = [item for item in failed if item[3] in alive]   # left the view: give up
            for host, port in {item[3] for item in failed}:
                self._replicator.mark_alive(host, port)
            retried, failed = self._push(failed)
            stats["sent"] += retried["sent"]
            stats["full"] += retried["full"]
            stats["down"] = len(failed)
        return stats

    # ------------------------------------------------------------------ rejoin

    def rejoin(self):
        """We are back in the view after a restart: SYNCING, recover_from_peers, READY.

        Only the current members are asked (a server outside the view is down; on Windows a
        connection to it would take up to the SYNC timeout). While SYNCING, SET/GET for our keys
        get ERR SYNCING and the client asks the other copy (Level 4).
        """
        _view_id, members, _ = self._current
        peers = [self._addr_of[self._id_of[p]] for p in members if p != self._me]
        self._node.ready = False
        try:
            results = self._recover(peers, self._me, self._node.store)
        finally:
            self._node.ready = True
        log.info("rejoin: READY with %s entries (t=%.3f)", self._node.store.count(), time.time())
        return results

    # ------------------------------------------------------------------ internals

    def _owners_for(self, members):
        """Ownership function for a sorted tuple of ports (cached: building a ring costs ~1 ms)."""
        fn = self._owner_cache.get(members)
        if fn is None:
            ids = [self._id_of[p] for p in sorted(members, key=self._file_index)]
            fn = make_owners(self._mode, ids, min(self._replicas, len(ids)), self._vnodes)
            self._owner_cache[members] = fn
        return fn

    def _file_index(self, port):
        return self._file_order.index(self._id_of[port])

    def _apply_locked(self, view_id, members):
        """Install a view (caller holds self._lock). Returns the old (view_id, members)."""
        old_id, old_members, _ = self._current
        self._current = (view_id, members, self._owners_for(members))
        return old_id, old_members

    def _after_change(self, old, new):
        """Log the change, decide whether we are rejoining, queue the repair."""
        old_id, old_members = old
        new_id, new_members = new
        log.info("view %s applied: %s (was %s: %s) (t=%.3f)", new_id, list(new_members),
                 old_id, list(old_members), time.time())
        rejoining = self._is_rejoin(old_id, old_members, new_members)
        if rejoining:
            # At once, not in the worker: from now on our GETs must not answer NOT_FOUND for keys
            # that we are about to pull.
            self._node.ready = False
        self._submit(lambda: self._change_task(old_members, new_members, new_id, rejoining))

    def _is_rejoin(self, old_id, old_members, new_members):
        """Are we a server that comes back into the view (and must pull its keys)?

        Clear case: we were not in the old view, now we are.
        Hidden case: a restarted process starts with the initial view (id 0, every server, us
        included), so it cannot see that it was out. But the survivors of a failure already
        received the view WITHOUT the failed server (id > 0). A server that still has id 0 when
        a full view arrives was therefore not part of the cluster meanwhile: it is the one that
        restarted. (A survivor at id 0 gets a view with fewer servers: no rejoin, it has its data.)
        """
        if self._me not in new_members:
            return False
        if self._me not in old_members:
            return True
        return old_id == 0 and new_members == self._all

    def _change_task(self, old_members, new_members, view_id, rejoining):
        """Worker: wait until every member has the view, push, then (if needed) pull."""
        time.sleep(self._settle)
        start = time.monotonic()
        try:
            # Servers that joined were "behind" in our Replicator (they were down): REPL them again
            for port in set(new_members) - set(old_members):
                if port != self._me:
                    self._replicator.mark_alive(*self._addr_of[self._id_of[port]])
            stats = self._repair(old_members, new_members)
            self.last_repair = dict(stats, view_id=view_id)
            log.info("repair done for view %s: sent %s, full %s, down %s in %.3f s (t=%.3f)",
                     view_id, stats["sent"], stats["full"], stats["down"],
                     time.monotonic() - start, time.time())
        finally:
            # Even if the push failed: a rejoining server set ready = False in handle_view and
            # must pull and become READY again, or it would answer ERR SYNCING forever
            if rejoining:
                self.rejoin()

    def _submit(self, task):
        with self._worker_lock:
            if self._worker is None:
                # Started lazily: most servers never see a view change. daemon=True: a running
                # repair does not keep a stopped server alive.
                self._worker = threading.Thread(target=self._work, daemon=True, name="repair")
                self._worker.start()
        self._tasks.put(task)

    def _work(self):
        while True:
            task = self._tasks.get()
            try:
                task()
            except Exception:                # a failed repair must not stop the next one
                log.exception("repair task failed")
            finally:
                self._tasks.task_done()

    def wait_idle(self, limit=10.0):
        """Wait until every queued repair/rejoin has finished (tests). TimeoutError after `limit` s."""
        end = time.monotonic() + limit
        while self._tasks.unfinished_tasks:
            if time.monotonic() > end:
                raise TimeoutError("repair tasks did not finish")
            time.sleep(0.005)
