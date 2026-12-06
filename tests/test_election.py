"""Tests for server/election.py (Level 5, Raft-lite election).

Most tests run WITHOUT NETWORK and WITHOUT WAITING: three Election objects work with a fake clock
and a fake network (Sim). Messages go directly to the other side's handle(); the clock is advanced
by hand. So 100 different random scenarios finish in under a second and give the same result in
every run. The last class (TestTcp) tries the same thing once with real TCP and a real clock.

Run (from the repository root):
    python -m unittest tests.test_election -v
"""

import logging
import random
import socket
import threading
import time
import unittest

from common.protocol import (
    ENCODING, encode_line, format_lead, format_vote, parse_lead_reply, parse_leader, parse_line,
    parse_vote_reply, read_line,
)
from server.election import CANDIDATE, FOLLOWER, LEADER, Election

# In the random scenarios leaders fail and step down often; the WARNING lines must not flood the
# test output. ERRORs (e.g. "second leader in the same term") are still shown.
logging.getLogger("election").setLevel(logging.ERROR)

HOST = "127.0.0.1"
PORTS = (5000, 5001, 5002)
RANGE = (1.5, 3.0)          # election timeout range from the plan (s)
HB = 0.5                    # heartbeat interval from the plan (s)
STEP = 0.01                 # step of the fake clock (s)


class Sim:
    """A cluster of N servers with a fake clock + fake network.

    down: ports that are down (receive no messages, send none, tick does not run).
    cut:  {(a, b), ...} directed broken links (for network partitions).
    leaders_seen: {term: {leader_port, ...}} who believes it is the leader at every step.
    """

    def __init__(self, ports=PORTS, seed=0, timeout_range=RANGE, heartbeat=HB):
        self.now = 0.0
        self.down = set()
        self.cut = set()
        self.leaders_seen = {}
        self.changes = {p: [] for p in ports}
        self.nodes = {}
        rng = random.Random(seed)
        for p in ports:
            peers = [(HOST, q) for q in ports if q != p]
            self.nodes[p] = Election(
                p, peers,
                on_leader_change=lambda port, term, me=p: self.changes[me].append((port, term)),
                timeout_range=timeout_range, heartbeat=heartbeat,
                send=lambda peer, line, me=p: self.send(me, peer, line),
                rng=random.Random(rng.random()), clock=lambda: self.now)

    def send(self, src, peer, line):
        dst = peer[1]
        if src in self.down or dst in self.down or (src, dst) in self.cut:
            return None                               # unreachable
        return self.nodes[dst].handle(parse_line(line))

    def step(self):
        self.now += STEP
        for p, node in self.nodes.items():
            if p not in self.down:
                node.tick()
        for p, node in self.nodes.items():
            if p not in self.down and node.is_leader():
                self.leaders_seen.setdefault(node.term(), set()).add(p)

    def run(self, seconds):
        for _ in range(int(round(seconds / STEP))):
            self.step()

    def run_until(self, condition, limit):
        """Advance until condition() is true; return the elapsed time (None if the limit is exceeded)."""
        start = self.now
        while self.now - start < limit:
            if condition():
                return self.now - start
            self.step()
        return None

    def leaders(self):
        """Servers that are up and believe they are the leader."""
        return [p for p, n in self.nodes.items() if p not in self.down and n.is_leader()]

    def one_leader(self):
        """Is there exactly one leader and does everyone who is up know it? If so, its port."""
        leaders = self.leaders()
        if len(leaders) != 1:
            return None
        known = {self.nodes[p].leader() for p in self.nodes if p not in self.down}
        return leaders[0] if known == {leaders[0]} else None


class TestStartup(unittest.TestCase):

    def test_initial_state(self):
        node = Election(5000, [(HOST, 5001)], send=lambda peer, line: None, clock=lambda: 0.0)
        self.assertEqual((node.state(), node.term(), node.leader()), (FOLLOWER, 0, None))
        self.assertEqual(parse_leader(node.handle(parse_line("LEADER"))), (0, None))

    def test_exactly_one_leader_is_elected(self):
        sim = Sim(seed=1)
        took = sim.run_until(lambda: sim.one_leader() is not None, 10)
        self.assertIsNotNone(took)
        self.assertLessEqual(took, RANGE[1] + 0.2)       # right when the first election timeout expires
        leader = sim.one_leader()
        terms = {n.term() for n in sim.nodes.values()}
        self.assertEqual(len(terms), 1)                  # everyone in the same term
        for p, node in sim.nodes.items():
            self.assertEqual(parse_leader(node.handle(parse_line("LEADER")))[1], leader)

    def test_leader_is_stable(self):
        # If nobody fails, the leader does not change for 20 s and the term does not grow (the heartbeat suppresses elections)
        sim = Sim(seed=2)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        leader, term = sim.one_leader(), sim.nodes[PORTS[0]].term()
        sim.run(20)
        self.assertEqual(sim.one_leader(), leader)
        self.assertEqual({n.term() for n in sim.nodes.values()}, {term})

    def test_on_leader_change_once(self):
        sim = Sim(seed=3)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        leader, term = sim.one_leader(), sim.nodes[PORTS[0]].term()
        sim.run(5)
        for p in PORTS:
            self.assertEqual(sim.changes[p], [(leader, term)], f"server {p}")


class TestSafety(unittest.TestCase):
    """Raft's election safety: NEVER two leaders in the same term."""

    def test_100_random_scenarios(self):
        rng = random.Random(42)
        for seed in range(100):
            with self.subTest(seed=seed):
                sim = Sim(seed=seed, timeout_range=(0.3, 0.6), heartbeat=0.1)   # short: more elections
                for _ in range(8):
                    sim.run(rng.uniform(0.2, 1.5))
                    leaders = sim.leaders()
                    if leaders and rng.random() < 0.7:
                        sim.down.add(rng.choice(leaders))           # bring the leader down
                    elif sim.down and rng.random() < 0.6:
                        sim.down.discard(rng.choice(sorted(sim.down)))   # bring one back
                    if len(sim.down) > 1:                           # at most one server down
                        sim.down.discard(min(sim.down))
                for term, ports in sim.leaders_seen.items():
                    self.assertEqual(len(ports), 1, f"term {term}: {ports}")

    def test_simultaneous_candidates(self):
        # If all three start with the SAME timeout (worst case), still at most one leader per term; one wins in the end
        sim = Sim(seed=0)
        for node in sim.nodes.values():
            node._rng = random.Random(7)                 # all the same number sequence -> the same timeouts
        sim.run(30)
        for term, ports in sim.leaders_seen.items():
            self.assertEqual(len(ports), 1, f"term {term}: {ports}")


class TestLeaderFailure(unittest.TestCase):

    def setUp(self):
        self.sim = Sim(seed=5)
        self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        self.old = self.sim.one_leader()
        self.old_term = self.sim.nodes[self.old].term()

    def test_new_leader_is_elected(self):
        self.sim.down.add(self.old)
        took = self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        self.assertIsNotNone(took)
        # A server becomes a candidate at the latest RANGE[1] after the last LEAD; the election ends in the same step
        self.assertLessEqual(took, RANGE[1] + HB + 0.1)
        new = self.sim.one_leader()
        self.assertNotEqual(new, self.old)
        self.assertGreater(self.sim.nodes[new].term(), self.old_term)

    def test_followers_report_the_new_leader(self):
        self.sim.down.add(self.old)
        self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        new = self.sim.one_leader()
        for p in PORTS:
            if p != self.old:
                self.assertEqual(self.sim.changes[p][-1], (new, self.sim.nodes[new].term()))

    def test_old_leader_becomes_follower_when_back(self):
        self.sim.down.add(self.old)
        self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        new = self.sim.one_leader()
        self.sim.down.discard(self.old)
        self.sim.run(1)
        # The old leader gets a LEAD with a higher term or sees ERR STALE -> follower
        self.assertEqual(self.sim.nodes[self.old].state(), FOLLOWER)
        self.assertEqual(self.sim.one_leader(), new)


class TestMajority(unittest.TestCase):

    def test_cannot_become_leader_alone(self):
        # 2 of 3 servers down: the remaining one becomes a candidate but cannot collect 2 votes, never becomes leader
        sim = Sim(seed=6)
        sim.down.update(PORTS[1:])
        sim.run(20)
        alone = sim.nodes[PORTS[0]]
        self.assertFalse(sim.leaders_seen)
        self.assertEqual(alone.state(), CANDIDATE)
        self.assertGreater(alone.term(), 3)               # it tried again and again

    def test_two_servers_are_enough(self):
        sim = Sim(seed=7)
        sim.down.add(PORTS[2])
        self.assertIsNotNone(sim.run_until(lambda: sim.one_leader() is not None, 10))

    def test_leader_in_minority_steps_down_in_partition(self):
        # The leader is cut off from the other two (both directions): they elect a new leader; the old leader
        # gets no majority confirmation and steps down by itself at the latest after RANGE[1] + HB (check quorum)
        sim = Sim(seed=8)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        old = sim.one_leader()
        others = [p for p in PORTS if p != old]
        for p in others:
            sim.cut.update({(old, p), (p, old)})
        sim.run(RANGE[1] + 2 * HB)
        self.assertFalse(sim.nodes[old].is_leader())
        self.assertIsNone(sim.nodes[old].leader())
        majority_leaders = [p for p in others if sim.nodes[p].is_leader()]
        self.assertEqual(len(majority_leaders), 1)
        # When the partition heals, the old leader recognizes the new leader
        sim.cut.clear()
        sim.run(1)
        self.assertEqual(sim.one_leader(), majority_leaders[0])


class TestHandle(unittest.TestCase):
    """The individual rules of handle() (no network, no tick)."""

    def node(self, term=0):
        n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: None,
                     clock=lambda: 0.0)
        if term:
            n._term = term
        return n

    def vote(self, node, term, port):
        return parse_vote_reply(node.handle(parse_line(format_vote(term, port))))

    def lead(self, node, term, port):
        return parse_lead_reply(node.handle(parse_line(format_lead(term, port))))

    def test_one_vote_per_term(self):
        n = self.node()
        self.assertEqual(self.vote(n, 1, 5001), (True, 1))
        self.assertEqual(self.vote(n, 1, 5002), (False, 1))   # same term, another candidate
        self.assertEqual(self.vote(n, 1, 5001), (True, 1))    # a repeat from the same candidate (lost answer) is harmless

    def test_new_term_frees_the_vote(self):
        n = self.node()
        self.vote(n, 1, 5001)
        self.assertEqual(self.vote(n, 2, 5002), (True, 2))
        self.assertEqual(n.term(), 2)

    def test_vote_for_old_term_is_rejected(self):
        n = self.node(term=5)
        self.assertEqual(self.vote(n, 4, 5001), (False, 5))   # the answer carries the current term
        self.assertEqual(n.term(), 5)

    def test_old_lead_stale(self):
        n = self.node(term=5)
        self.assertEqual(n.handle(parse_line(format_lead(4, 5001))), "ERR STALE 5")
        self.assertIsNone(n.leader())

    def test_lead_is_accepted(self):
        n = self.node(term=3)
        self.assertEqual(self.lead(n, 3, 5001), (True, 3))
        self.assertEqual((n.leader(), n.state()), (5001, FOLLOWER))
        self.assertEqual(parse_leader(n.handle(parse_line("LEADER"))), (3, 5001))

    def test_lead_with_higher_term_switches_term(self):
        n = self.node(term=3)
        self.assertEqual(self.lead(n, 7, 5002), (True, 7))
        self.assertEqual((n.term(), n.leader()), (7, 5002))

    def test_candidate_accepts_lead_of_same_term(self):
        n = self.node(term=3)
        n._state, n._voted_for = CANDIDATE, 5000
        self.assertEqual(self.lead(n, 3, 5001), (True, 3))
        self.assertEqual(n.state(), FOLLOWER)

    def test_leader_steps_down_on_lead_with_higher_term(self):
        changes = []
        n = Election(5000, [(HOST, 5001)], on_leader_change=lambda p, t: changes.append((p, t)),
                     send=lambda peer, line: None, clock=lambda: 0.0)
        n._term, n._state, n._leader = 4, LEADER, 5000
        self.lead(n, 5, 5001)
        self.assertEqual((n.state(), n.leader(), n.term()), (FOLLOWER, 5001, 5))
        self.assertEqual(changes[-1], (5001, 5))

    def test_unknown_command(self):
        self.assertEqual(self.node().handle(parse_line("PING 5001")), "ERR UNKNOWN")


class TestBrokenAnswers(unittest.TestCase):

    def test_broken_answer_is_not_a_vote(self):
        # The other two answer every VOTE with nonsense: the candidate must never become leader
        for garbage in ("VOTE_OK", "VOTE_OK x", "OK 1", "PONG", "ERR UNKNOWN", ""):
            with self.subTest(answer=garbage):
                now = [0.0]
                n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: garbage,
                             timeout_range=(0.1, 0.2), rng=random.Random(1), clock=lambda: now[0])
                for _ in range(300):
                    now[0] += STEP
                    n.tick()
                self.assertFalse(n.is_leader())

    def test_rejection_with_higher_term_ends_candidacy(self):
        now = [0.0]
        n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: "VOTE_NO 9",
                     timeout_range=(0.1, 0.2), rng=random.Random(1), clock=lambda: now[0])
        while n.term() == 0:
            now[0] += STEP
            n.tick()
        self.assertEqual((n.term(), n.state()), (9, FOLLOWER))

    def test_confirmation_with_old_term_does_not_count(self):
        # A delayed answer: a VOTE_OK given in the previous term. It is not a vote of this term and must not count.
        now = [0.0]
        n = Election(5000, [(HOST, 5001), (HOST, 5002)],
                     send=lambda peer, line: f"VOTE_OK {int(line.split()[1]) - 1}" if line.startswith("VOTE")
                     else None,
                     timeout_range=(0.1, 0.2), rng=random.Random(1), clock=lambda: now[0])
        n._term = 1
        for _ in range(100):
            now[0] += STEP
            n.tick()
        self.assertFalse(n.is_leader())

    def test_lead_during_vote_wins(self):
        # While the candidate sends its VOTEs, a LEAD arrives from the leader of the same term (another candidate won).
        # Even if the votes arrive later, this server must NOT become leader: there would be two leaders in the same term.
        now = [0.0]
        holder = {}

        def send(peer, line):
            if line.startswith("VOTE"):
                term = int(line.split()[1])
                holder["n"].handle(parse_line(format_lead(term, 5002)))   # the LEAD arrives exactly now
                return f"VOTE_OK {term}"
            return None

        n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=send, timeout_range=(0.1, 0.2),
                     rng=random.Random(1), clock=lambda: now[0])
        holder["n"] = n
        while n.term() == 0:
            now[0] += STEP
            n.tick()
        self.assertFalse(n.is_leader())
        self.assertEqual((n.state(), n.leader()), (FOLLOWER, 5002))

    def test_voting_restarts_election_timeout(self):
        # Raft: a follower that votes gives the candidate time to become leader (it resets its own timeout).
        # Without the reset, it would become a candidate itself before the candidate it voted for could send LEAD, and spoil the election.
        now = [0.0]
        n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: None,
                     timeout_range=(1.0, 1.0), clock=lambda: now[0])
        n.tick()                                           # the timeout started at 0 and expires at 1.0
        now[0] = 0.9
        self.assertEqual(n.handle(parse_line(format_vote(1, 5001))), "VOTE_OK 1")
        now[0] = 1.5                                        # the old timeout has expired, the new one (1.9) has not
        n.tick()
        self.assertEqual((n.state(), n.term()), (FOLLOWER, 1))
        now[0] = 2.0
        n.tick()
        self.assertEqual((n.state(), n.term()), (CANDIDATE, 2))

    def test_callback_error_does_not_stop_election(self):
        sim = Sim(seed=9)
        for node in sim.nodes.values():
            node._on_change = lambda port, term: 1 / 0
        with self.assertLogs("election", level="ERROR"):
            took = sim.run_until(lambda: sim.one_leader() is not None, 10)
        self.assertIsNotNone(took)


class TestParallelSend(unittest.TestCase):
    """A dead peer (on Windows connecting takes up to the 0.3 s timeout) must not delay the message to
    the live peer. If they were sent one after another, the VOTE to the live peer would be 0.3 s late
    whenever the dead peer came first in the list, and in that time the other follower could also become
    a candidate and split the votes (Windows, 06.12)."""

    DEAD, ALIVE = (HOST, 5001), (HOST, 5002)

    def make(self, answer_for_alive):
        arrivals = []
        start = [None]

        def send(peer, line):
            if peer == self.DEAD:
                time.sleep(0.3)                           # Windows: a closed port waits for the whole timeout
                return None
            arrivals.append((line.split()[0], time.monotonic() - start[0]))
            return answer_for_alive(line)

        now = [0.0]
        node = Election(5000, [self.DEAD, self.ALIVE], send=send, timeout_range=(0.1, 0.2),
                        heartbeat=0.05, rng=random.Random(1), clock=lambda: now[0])
        return node, now, start, arrivals

    def test_vote_not_stuck_on_dead_peer(self):
        node, now, start, arrivals = self.make(lambda line: f"VOTE_OK {line.split()[1]}"
                                               if line.startswith("VOTE") else f"OK {line.split()[1]}")
        node.tick()                                       # the counter starts
        now[0] = 1.0                                      # the election timeout expired
        start[0] = time.monotonic()
        node.tick()                                       # becomes a candidate, sends VOTE, becomes leader, sends LEAD
        votes = [t for kind, t in arrivals if kind == "VOTE"]
        self.assertEqual(len(votes), 1)
        self.assertLess(votes[0], 0.1)                    # did not wait for the dead peer
        self.assertTrue(node.is_leader())                 # 2 votes (itself + the live peer) = majority

    def test_lead_not_stuck_on_dead_peer(self):
        node, now, start, arrivals = self.make(lambda line: f"OK {line.split()[1]}")
        node._term, node._state, node._leader, node._last_quorum = 3, LEADER, 5000, 0.0
        node._deadline, node._next_heartbeat = 10.0, 0.0
        now[0] = 0.1
        start[0] = time.monotonic()
        node.tick()
        leads = [t for kind, t in arrivals if kind == "LEAD"]
        self.assertEqual(len(leads), 1)
        self.assertLess(leads[0], 0.1)


class TestSure(unittest.TestCase):
    """Offline prediction for the measurement: when is there a new leader after the leader fails? (table in section 7)"""

    def test_new_leader_time_in_expected_range(self):
        times = []
        for seed in range(30):
            sim = Sim(seed=100 + seed)
            sim.run_until(lambda: sim.one_leader() is not None, 10)
            sim.run(HB * 1.5)                                 # let the leader have sent at least one LEAD
            sim.down.add(sim.one_leader())
            times.append(sim.run_until(lambda: sim.one_leader() is not None, 10))
        self.assertNotIn(None, times)
        # At most HB between the last LEAD and the failure; then the election within RANGE
        self.assertGreaterEqual(min(times), RANGE[0] - HB - STEP)
        self.assertLessEqual(max(times), RANGE[1] + STEP)


class TestTcp(unittest.TestCase):
    """Real TCP and a real clock: do the default transport (tcp_send) and start()/stop() work?"""

    def setUp(self):
        self.servers = []
        socks = []
        for _ in range(3):
            s = socket.socket()
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((HOST, 0))
            s.listen(16)
            s.settimeout(0.1)
            socks.append(s)
        ports = [s.getsockname()[1] for s in socks]
        self.stop = threading.Event()
        self.nodes = {}
        for s, p in zip(socks, ports):
            node = Election(p, [(HOST, q) for q in ports if q != p], timeout_range=(0.3, 0.6),
                            heartbeat=0.1)
            self.nodes[p] = node
            t = threading.Thread(target=self.serve, args=(s, node), daemon=True)
            t.start()
            self.servers.append((s, t))
        for node in self.nodes.values():
            node.start()

    def serve(self, sock, node):
        """A small server: on every connection it reads the lines and passes them to election.handle."""
        while not self.stop.is_set():
            try:
                conn, _ = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self.serve_conn, args=(conn, node), daemon=True).start()

    def serve_conn(self, conn, node):
        try:
            reader = conn.makefile("r", encoding=ENCODING, newline="\n")
            while True:
                line = read_line(reader)
                if line is None:
                    return
                conn.sendall(encode_line(node.handle(parse_line(line))))
        except OSError:
            pass
        finally:
            conn.close()

    def tearDown(self):
        for node in self.nodes.values():
            node.stop()
        self.stop.set()
        for s, t in self.servers:
            t.join(timeout=2)
            s.close()

    def wait_one_leader(self, nodes, limit=5.0):
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            leaders = [p for p, n in nodes.items() if n.is_leader()]
            if len(leaders) == 1 and {n.leader() for n in nodes.values()} == set(leaders):
                return leaders[0]
            time.sleep(0.02)
        return None

    def test_election_and_reelection_on_real_network(self):
        leader = self.wait_one_leader(self.nodes)
        self.assertIsNotNone(leader)
        # Stop the leader (its thread stops and its server no longer answers)
        self.nodes[leader].stop()
        for s, _t in self.servers:
            if s.getsockname()[1] == leader:
                s.close()
        rest = {p: n for p, n in self.nodes.items() if p != leader}
        new = self.wait_one_leader(rest)
        self.assertIsNotNone(new)
        self.assertNotEqual(new, leader)


if __name__ == "__main__":
    unittest.main()
