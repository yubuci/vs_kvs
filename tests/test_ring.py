"""Unit tests for common/ring.py (Level 3: placement of keys on servers).

No servers and no network: everything here is pure computation.

Run (from the repository root):
    python -m unittest tests.test_ring -v
"""

import itertools
import unittest

from common.ring import (
    DEFAULT_VNODES, MAX_NODES, HashRing, make_owners, make_placement, modn_node_for, node_id,
    stable_hash,
)

N3 = ["127.0.0.1:5000", "127.0.0.1:5001", "127.0.0.1:5002"]
N4 = N3 + ["127.0.0.1:5003"]
KEYS = [f"key{i}" for i in range(10_000)]


def expected_owner(ring, key):
    """Reference implementation by linear scan: first point strictly greater than the hash, else the first."""
    h = stable_hash(key)
    for position, owner in zip(ring._hashes, ring._owners):
        if position > h:
            return owner
    return ring._owners[0]                         # past the last point: wrap around


class TestNodeIdUndHash(unittest.TestCase):
    def test_node_id(self):
        self.assertEqual(node_id("127.0.0.1", 5000), "127.0.0.1:5000")

    def test_stable_hash_fixed_values(self):
        # Fixed values: if these change, client, server and measurements would disagree
        self.assertEqual(stable_hash("k1"), 13130158380201725656)
        self.assertEqual(stable_hash("127.0.0.1:5000#0"), 7220134451442776037)
        self.assertEqual(stable_hash(""), 15284527576400310788)
        self.assertEqual(stable_hash("şehir"), 10271886199675276094)   # UTF-8, not the platform encoding

    def test_stable_hash_range(self):
        for key in KEYS[:1000]:
            h = stable_hash(key)
            self.assertIsInstance(h, int)
            self.assertTrue(0 <= h < 2 ** 64)      # unsigned 64-bit


class TestHashRingSetup(unittest.TestCase):
    def test_invalid_inputs(self):
        for nodes, vnodes in [([], 50), (N3, 0), (N3, -1), (N3 + [N3[0]], 50)]:
            with self.subTest(nodes=nodes, vnodes=vnodes):
                with self.assertRaises(ValueError):
                    HashRing(nodes, vnodes)

    def test_number_of_points_and_nodes(self):
        ring = HashRing(N3, vnodes=7)
        self.assertEqual(len(ring._hashes), 3 * 7)
        self.assertEqual(ring._hashes, sorted(ring._hashes))
        self.assertEqual(ring.nodes, N3)            # the order it was given
        self.assertEqual(HashRing(N3).vnodes, DEFAULT_VNODES)

    def test_nodes_is_a_copy(self):
        ring = HashRing(N3)
        ring.nodes.append("x")                      # changing the returned list must not change the ring
        self.assertEqual(ring.nodes, N3)

    def test_single_node_gets_everything(self):
        ring = HashRing(["127.0.0.1:5000"])
        self.assertEqual({ring.node_for(k) for k in KEYS[:1000]}, {"127.0.0.1:5000"})


class TestNodeFor(unittest.TestCase):
    def test_same_as_reference(self):
        # Catches off-by-one mistakes in the bisect / wrap-around logic
        for vnodes in (1, 10, 50):
            ring = HashRing(N3, vnodes)
            for key in KEYS[:2000]:
                self.assertEqual(ring.node_for(key), expected_owner(ring, key), (vnodes, key))

    def test_same_key_same_node(self):
        a, b = HashRing(N3), HashRing(N3)           # two separate rings, like client and server
        for key in KEYS[:1000]:
            self.assertEqual(a.node_for(key), b.node_for(key))

    def test_node_order_does_not_matter(self):
        base = HashRing(N3)
        for order in itertools.permutations(N3):
            ring = HashRing(list(order))
            for key in KEYS[:500]:
                self.assertEqual(ring.node_for(key), base.node_for(key))

    def test_wrap_around(self):
        ring = HashRing(N3, vnodes=1)
        last = ring._hashes[-1]
        # Find a key whose hash lies after the last point: it must go to the first point
        key = next(k for k in (f"w{i}" for i in range(100_000)) if stable_hash(k) > last)
        self.assertEqual(ring.node_for(key), ring._owners[0])
        # A key just before the first point also goes to the first point (no wrap needed)
        key = next(k for k in (f"w{i}" for i in range(100_000)) if stable_hash(k) < ring._hashes[0])
        self.assertEqual(ring.node_for(key), ring._owners[0])

    def test_hash_equal_to_point_goes_to_next(self):
        # bisect_right: a hash equal to a point's position belongs to the NEXT point
        ring = HashRing(N3, vnodes=1)
        point_text = f"{ring._owners[0]}#0"         # this text hashes exactly to the first point
        self.assertEqual(stable_hash(point_text), ring._hashes[0])
        self.assertEqual(ring.node_for(point_text), ring._owners[1])


class TestConsistentHashing(unittest.TestCase):
    def test_adding_a_node_moves_keys_only_to_it(self):
        old, new = HashRing(N3), HashRing(N4)
        moved = [k for k in KEYS if old.node_for(k) != new.node_for(k)]
        for key in moved:
            self.assertEqual(new.node_for(key), "127.0.0.1:5003")   # never between old nodes
        self.assertTrue(0.15 < len(moved) / len(KEYS) < 0.35, len(moved))   # about 1/4

    def test_removing_a_node_moves_only_its_keys(self):
        old, new = HashRing(N4), HashRing(N3)
        for key in KEYS:
            if old.node_for(key) != "127.0.0.1:5003":
                self.assertEqual(new.node_for(key), old.node_for(key))  # untouched

    def test_modn_moves_most(self):
        moved = sum(modn_node_for(k, N3) != modn_node_for(k, N4) for k in KEYS)
        self.assertTrue(0.70 < moved / len(KEYS) < 0.80, moved)   # about 3/4: the comparison

    def test_balanced_with_50_vnodes(self):
        ring = HashRing(N3)
        counts = {n: 0 for n in N3}
        for key in KEYS:
            counts[ring.node_for(key)] += 1
        for node, count in counts.items():
            self.assertTrue(0.25 < count / len(KEYS) < 0.42, (node, count))


class TestNodesFor(unittest.TestCase):
    def setUp(self):
        self.ring = HashRing(N3)

    def test_two_different_physical_nodes(self):
        for key in KEYS[:500]:
            pair = self.ring.nodes_for(key, 2)
            self.assertEqual(len(pair), 2)
            self.assertEqual(len(set(pair)), 2)
            self.assertEqual(pair[0], self.ring.node_for(key))   # the first one is the owner

    def test_too_large_n_gives_all(self):
        for key in KEYS[:200]:
            nodes = self.ring.nodes_for(key, 5)
            self.assertEqual(sorted(nodes), sorted(N3))

    def test_small_n(self):
        self.assertEqual(self.ring.nodes_for("k1", 1), [self.ring.node_for("k1")])
        self.assertEqual(self.ring.nodes_for("k1", 0), [])

    def test_terminates_with_one_vnode_too(self):
        ring = HashRing(N3, vnodes=1)
        self.assertEqual(sorted(ring.nodes_for("k1", 3)), sorted(N3))


class TestModnUndPlacement(unittest.TestCase):
    def test_modn(self):
        for key in KEYS[:500]:
            self.assertEqual(modn_node_for(key, N3), N3[stable_hash(key) % 3])

    def test_modn_order_matters(self):
        # Unlike the ring, mod N depends on the order of the list
        reordered = list(reversed(N3))
        self.assertTrue(any(modn_node_for(k, N3) != modn_node_for(k, reordered) for k in KEYS[:100]))

    def test_make_placement_ring(self):
        place = make_placement("ring", N3)
        ring = HashRing(N3)
        for key in KEYS[:500]:
            self.assertEqual(place(key), ring.node_for(key))

    def test_make_placement_passes_vnodes(self):
        place = make_placement("ring", N3, vnodes=1)
        ring = HashRing(N3, vnodes=1)
        for key in KEYS[:500]:
            self.assertEqual(place(key), ring.node_for(key))

    def test_make_placement_modn(self):
        place = make_placement("modn", N3)
        for key in KEYS[:500]:
            self.assertEqual(place(key), modn_node_for(key, N3))

    def test_make_placement_errors(self):
        with self.assertRaises(ValueError):
            make_placement("unknown", N3)
        with self.assertRaises(ValueError):
            make_placement("modn", [])
        with self.assertRaises(ValueError):
            make_placement("ring", [])


class TestMakeOwners(unittest.TestCase):
    """Level 4: make_owners(mode, nodes, n) -> key -> [owner, backup, ...]."""

    def test_max_nodes(self):
        self.assertEqual(MAX_NODES, 16)            # seq = clock * 16 + node_index

    def test_n1_same_as_level3(self):
        # n = 1 must give exactly the Level 3 placement, for every key
        for mode in ("ring", "modn"):
            for vnodes in (1, 50):
                place = make_placement(mode, N3, vnodes)
                owners = make_owners(mode, N3, 1, vnodes)
                for key in KEYS:
                    self.assertEqual(owners(key), [place(key)], (mode, vnodes, key))

    def test_ring_n2_two_different_nodes(self):
        owners = make_owners("ring", N3, 2)
        ring = HashRing(N3)
        for key in KEYS[:2000]:
            pair = owners(key)
            self.assertEqual(len(set(pair)), 2)
            self.assertEqual(pair[0], ring.node_for(key))          # the owner comes first
            self.assertEqual(pair, ring.nodes_for(key, 2))

    def test_modn_two_consecutive_nodes(self):
        owners = make_owners("modn", N3, 2)
        for key in KEYS[:2000]:
            i = stable_hash(key) % 3
            self.assertEqual(owners(key), [N3[i], N3[(i + 1) % 3]])  # wraps around at the end

    def test_n_equals_number_of_nodes(self):
        for mode in ("ring", "modn"):
            owners = make_owners(mode, N3, 3)
            for key in KEYS[:200]:
                self.assertEqual(sorted(owners(key)), sorted(N3), mode)

    def test_vnodes_are_passed(self):
        owners = make_owners("ring", N3, 2, vnodes=1)
        ring = HashRing(N3, vnodes=1)
        for key in KEYS[:500]:
            self.assertEqual(owners(key), ring.nodes_for(key, 2))

    def test_ring_node_order_does_not_matter(self):
        base = make_owners("ring", N3, 2)
        for order in itertools.permutations(N3):
            owners = make_owners("ring", list(order), 2)
            for key in KEYS[:300]:
                self.assertEqual(owners(key), base(key))

    def test_with_n_two_every_node_carries_load(self):
        # 3 servers, 2 copies: every server holds roughly 2/3 of the keys
        owners = make_owners("ring", N3, 2)
        counts = {n: 0 for n in N3}
        for key in KEYS:
            for node in owners(key):
                counts[node] += 1
        self.assertEqual(sum(counts.values()), 2 * len(KEYS))
        for node, count in counts.items():
            self.assertTrue(0.55 < count / len(KEYS) < 0.80, (node, count))

    def test_errors(self):
        for mode in ("ring", "modn"):
            for n in (0, -1, 4):                                   # n < 1 or n > len(nodes)
                with self.subTest(mode=mode, n=n):
                    with self.assertRaises(ValueError):
                        make_owners(mode, N3, n)
            with self.assertRaises(ValueError):
                make_owners(mode, [], 1)                          # no nodes at all
        with self.assertRaises(ValueError):
            make_owners("unknown", N3, 2)
        with self.assertRaises(ValueError):
            make_owners("modn", N3 + [N3[0]], 2)                  # duplicate node
        with self.assertRaises(ValueError):
            make_owners("ring", N3 + [N3[0]], 2)


if __name__ == "__main__":
    unittest.main()