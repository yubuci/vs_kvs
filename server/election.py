"""
Level 5: leader election (Raft-lite). See the Level 5 plan (3.1 and 3.5) and docs/protokol.md 1.4.

Only the ELECTION part of Raft (Ongaro & Ousterhout 2014):
  - Every server is a follower, candidate or leader and keeps a "term" counter.
  - A follower that hears nothing from a leader for a certain time (random 1.5-3 s) becomes a
    candidate: it increments its term, votes for itself and asks the others for a VOTE.
  - Whoever gets the votes of a majority (2 of 3 servers) becomes leader and sends LEAD every 500 ms.
  - Every server gives AT MOST ONE vote per term. So there cannot be two leaders in the same term:
    both need a majority, and two majorities overlap in at least one server.
  - Everyone (including the leader) who sees a higher term switches to that term and becomes a follower.
A small addition to Raft ("check quorum"): a leader that gets no LEAD confirmation from a majority
for the longest election timeout steps down by itself. So an old leader in a minority (cut off from
the network) does not claim "I am the leader" forever; the majority side has elected a new leader by then.
Deliberately NOT included: log replication (the data is carried by the Level 4 replication), the
log comparison when voting, and writing term/vote to disk (a restarting server starts at term 0).

Design: time and network are passed in from outside, so the class can be tested without network
and without waiting.
  - tick(now): says "the time is now"; if a timeout has expired it starts an election or sends LEAD.
    start() calls it in a thread with the real clock; the tests call it themselves with a fake clock.
  - send(peer, line) -> answer line or None: TCP with KVClient by default; in the tests a function
    that calls the other Election object's handle() directly.
  - rng: for the random election timeouts (a seeded random.Random in the tests).
Messages are sent to the peers IN PARALLEL (_broadcast): Windows does not refuse a connection to a
closed port at once, it waits for the 0.3 s timeout. If they were sent one after another, the VOTE
to the live peer would be 0.3 s late whenever the dead leader came first in the list; in that time
the other follower could also become a candidate and split the votes (seen in the Windows
measurement: in one run two rounds of split vote, 6.5 s).
The lock is NOT held while waiting for the network: if two candidates send each other a VOTE at the
same time, both must be able to answer the other's request (with the lock held, both would wait for
the other's timeout).
"""

import logging
import random
import threading
import time

from client.client import KVClient, KVError
from common.protocol import (
    CMD_LEAD, CMD_LEADER, CMD_VOTE, ERR_UNKNOWN, format_lead, format_lead_reply, format_leader,
    format_vote, format_vote_reply, parse_lead_reply, parse_vote_reply,
)

log = logging.getLogger("election")

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"

TIMEOUT_RANGE = (1.5, 3.0)   # s; the election timeout is random within this range (plan 3.1)
HEARTBEAT = 0.5              # s; the leader sends LEAD at this interval
SEND_TIMEOUT = 0.3           # s; wait at most this long for the answer to a single VOTE/LEAD
TICK = 0.02                  # s; wake-up interval of the thread in start()


def tcp_send(peer, line, timeout=SEND_TIMEOUT):
    """Default transport: send one line, return the answer; None if unreachable. Never raises.

    A new connection for every message: election messages are rare (a few per second), keeping
    a connection gives nothing but adds the complexity of handling a broken connection.
    """
    host, port = peer
    try:
        with KVClient(host, port, timeout=timeout) as client:
            return client.send_command(line)
    except KVError:
        return None


class Election:
    """The election state of one server. Thread-safe: handle() is called from server threads, tick() from its own thread."""

    def __init__(self, my_port, peers, on_leader_change=None, timeout_range=TIMEOUT_RANGE,
                 heartbeat=HEARTBEAT, send=None, rng=None, clock=time.monotonic):
        """
        my_port           the port this server listens on (sent in VOTE and LEAD)
        peers             list of (host, port): all servers in the cluster EXCEPT itself
        on_leader_change  function(leader_port | None, term); called when the known leader changes
                          (outside the lock; it may call handle()/is_leader())
        send              function(peer, line) -> answer | None; default tcp_send
        """
        self._me = my_port
        self._peers = list(peers)
        self._on_change = on_leader_change
        self._range = timeout_range
        self._heartbeat = heartbeat
        self._send = send or tcp_send
        self._rng = rng or random.Random()
        self._clock = clock

        self._lock = threading.Lock()
        self._state = FOLLOWER
        self._term = 0
        self._voted_for = None           # the port we voted for in this term (None: no vote yet)
        self._leader = None              # port of the known leader (None: unknown)
        self._deadline = None            # become a candidate if there is no news from the leader by this time (set on the first tick)
        self._next_heartbeat = 0.0       # as leader: time of the next LEAD
        self._last_quorum = 0.0          # as leader: the last moment a majority confirmed our LEAD
        self._majority = (len(self._peers) + 1) // 2 + 1   # 3 servers -> 2, 5 -> 3, 1 -> 1

        self._thread = None
        self._stop = threading.Event()

    # --- state read from outside ------------------------------------------------------

    def is_leader(self):
        with self._lock:
            return self._state == LEADER

    def leader(self):
        """Port of the known leader; our own port if we are the leader; None if unknown."""
        with self._lock:
            return self._leader

    def term(self):
        with self._lock:
            return self._term

    def state(self):
        with self._lock:
            return self._state

    # --- incoming requests (called by server.py) ---------------------------------------

    def handle(self, req):
        """Answer to VOTE, LEAD and LEADER requests. req: the Request returned by protocol.parse_line."""
        if req.cmd == CMD_LEADER:
            with self._lock:
                return format_leader(self._term, self._leader)
        if req.cmd == CMD_VOTE:
            return self._handle_vote(req.term, req.port)
        if req.cmd == CMD_LEAD:
            return self._handle_lead(req.term, req.port)
        return ERR_UNKNOWN

    def _handle_vote(self, term, candidate):
        changed = None
        with self._lock:
            if term < self._term:
                return format_vote_reply(False, self._term)      # an old election: no vote
            if term > self._term:
                changed = self._step_down(term)                  # a new term: our vote is free again
            if self._voted_for in (None, candidate):             # at most one vote per term
                self._voted_for = candidate
                self._reset_deadline()        # we voted: this candidate will become leader, give it time (Raft)
                reply = format_vote_reply(True, self._term)
            else:
                reply = format_vote_reply(False, self._term)
        self._notify(changed)
        return reply

    def _handle_lead(self, term, leader):
        changed = None
        with self._lock:
            if term < self._term:
                return format_lead_reply(False, self._term)      # an old leader: ERR STALE <current term>
            if term > self._term:
                changed = self._step_down(term)
            elif self._state == LEADER and leader != self._me:
                # A second leader in the same term: should be impossible because of the majority rule. If it
                # happens, the safe side is to step back; it is logged so that tests and measurements see it.
                log.error("term %s: second leader %s seen (I am the leader too)", term, leader)
                changed = self._step_down(term)
            self._state = FOLLOWER                               # we accept LEAD even as a candidate
            if self._leader != leader:
                self._leader = leader
                changed = (leader, self._term)
            self._reset_deadline()
            reply = format_lead_reply(True, self._term)
        self._notify(changed)
        return reply

    # --- the part that advances with time ----------------------------------------------

    def tick(self, now=None):
        """Do what is due at time now: start an election or send LEAD if a timeout has expired."""
        now = self._clock() if now is None else now
        with self._lock:
            if self._deadline is None:
                self._reset_deadline(now)                         # first tick: the counter starts now
                return
            if self._state == LEADER:
                if now - self._last_quorum > self._range[1]:
                    # check quorum: no majority confirmation for the longest election timeout -> step down
                    log.warning("term %s: majority not reachable, stepping down as leader", self._term)
                    self._state = FOLLOWER
                    self._leader = None
                    self._reset_deadline(now)
                    changed = (None, self._term)
                    action = None
                elif now < self._next_heartbeat:
                    return
                else:
                    self._next_heartbeat = now + self._heartbeat
                    action, term = "lead", self._term
            elif now >= self._deadline:
                action, term = "elect", self._start_election(now)
            else:
                return
        # The lock is released: the network wait happens here
        if action is None:
            self._notify(changed)
        elif action == "lead":
            self._send_heartbeats(term)
        else:
            self._run_election(term)

    def _start_election(self, now):
        """(lock held) become a candidate: term + 1, vote for ourselves, new election timeout."""
        self._term += 1
        self._state = CANDIDATE
        self._voted_for = self._me
        self._leader = None
        self._reset_deadline(now)    # if this election has no result (split vote), try again when the new timeout expires
        log.info("term %s: became candidate", self._term)
        return self._term

    def _broadcast(self, line):
        """Send line to all peers AT THE SAME TIME; return the answers in peer order (None: no answer).

        One thread per peer: a slow or dead peer does not delay the message to the others.
        The total time is that of the slowest peer (send's own timeout), not the sum.
        """
        replies = [None] * len(self._peers)

        def ask(i, peer):
            try:
                replies[i] = self._send(peer, line)
            except Exception:                                     # the transport should not raise; still, treat it as "no answer"
                log.exception("could not send to %s", peer)

        threads = [threading.Thread(target=ask, args=(i, peer), daemon=True)
                   for i, peer in enumerate(self._peers)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        return replies

    def _run_election(self, term):
        """Send the VOTEs, count the votes, become leader if there is a majority."""
        votes = 1                                                 # our own vote
        line = format_vote(term, self._me)
        for raw in self._broadcast(line):
            reply = parse_vote_reply(raw or "")
            if reply is None:
                continue                                          # unreachable or broken: no vote
            granted, their_term = reply
            if their_term > term:
                self._observe_term(their_term)                    # we are behind
                return
            if granted and their_term == term:
                votes += 1
        changed = None
        with self._lock:
            # The state may have changed while we waited for the network (another LEAD/VOTE arrived): we
            # become leader only if we are still the candidate of the same term
            if self._state == CANDIDATE and self._term == term and votes >= self._majority:
                self._state = LEADER
                self._leader = self._me
                now = self._clock()
                self._next_heartbeat = now + self._heartbeat      # the first LEAD goes out right below
                self._last_quorum = now                           # the majority that voted = the first confirmation
                changed = (self._me, term)
                log.info("term %s: became leader (%s votes)", term, votes)
        self._notify(changed)
        if changed:
            self._send_heartbeats(term)

    def _send_heartbeats(self, term):
        line = format_lead(term, self._me)
        acks = 1                                                  # ourselves
        for raw in self._broadcast(line):
            reply = parse_lead_reply(raw or "")
            if reply is None:
                continue                                          # unreachable: no confirmation
            accepted, their_term = reply
            if not accepted and their_term > term:
                self._observe_term(their_term)                    # ERR STALE: there is a newer term
                return
            if accepted and their_term == term:
                acks += 1
        if acks >= self._majority:
            with self._lock:
                if self._state == LEADER and self._term == term:
                    self._last_quorum = self._clock()

    def _observe_term(self, term):
        """We saw a higher term in an answer: switch to that term and become a follower."""
        changed = None
        with self._lock:
            if term > self._term:
                changed = self._step_down(term)
                self._reset_deadline()
        self._notify(changed)

    def _step_down(self, term):
        """(lock held) switch to the new term, become a follower. Returns (port, term) if the leader information changed."""
        was_leader = self._leader
        self._term = term
        self._state = FOLLOWER
        self._voted_for = None
        self._leader = None
        return (None, term) if was_leader is not None else None

    def _reset_deadline(self, now=None):
        now = self._clock() if now is None else now
        self._deadline = now + self._rng.uniform(*self._range)

    def _notify(self, changed):
        if changed and self._on_change:
            try:
                self._on_change(*changed)
            except Exception:                                     # an error in the callback must not stop the election
                log.exception("error in on_leader_change")

    # --- thread ---------------------------------------------------------------------

    def start(self):
        """Starts the thread that calls tick() in the background with the real clock."""
        if self._thread is not None:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="election", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
            self._thread = None

    def _loop(self):
        while not self._stop.wait(TICK):
            try:
                self.tick()
            except Exception:                                     # if the thread dies, the election stops silently
                log.exception("error in tick")
