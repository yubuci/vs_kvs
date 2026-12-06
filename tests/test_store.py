"""Unit tests for server/store.py.

Run (from the repository root):
    python -m unittest tests.test_store -v
"""

import threading
import unittest

from common.protocol import ERR_FULL, ERR_KEY, ERR_VALUE, MAX_KEYS, MAX_KEY_LEN, MAX_VALUE_LEN
from server.store import Store


class TestStore(unittest.TestCase):
    def test_set_get(self):
        s = Store()
        err, seq = s.set("k1", "hello world") 
        self.assertIsNone(err)                            
        self.assertEqual(seq, 1)                         
        self.assertEqual(s.get("k1"), "hello world")    
        self.assertEqual(s.count(), 1)

    def test_missing_key(self):
        self.assertIsNone(Store().get("missing"))

    def test_update_does_not_increase_count(self):
        s = Store()
        s.set("k1", "a")
        s.set("k1", "b")
        self.assertEqual(s.get("k1"), "b")
        self.assertEqual(s.count(), 1)

    def test_invalid_key_and_value(self):
        s = Store()
        err, seq = s.set("", "v")
        self.assertEqual(err, ERR_KEY)
        err, seq = s.set("a" * (MAX_KEY_LEN + 1), "v")
        self.assertEqual(err ,ERR_KEY)
        err, seq = s.set("a b", "v")
        self.assertEqual(err ,ERR_KEY)
        err, seq = s.set("k1", "")
        self.assertEqual(err, ERR_VALUE)
        err, seq = s.set("k1", "x" * (MAX_VALUE_LEN + 1))
        self.assertEqual(err, ERR_VALUE)
        self.assertEqual(s.count(), 0)   # an invalid request must not write anything

    def test_limit_values_are_valid(self):
        s = Store()
        err, seq = s.set("a" * MAX_KEY_LEN, "x" * MAX_VALUE_LEN)
        self.assertIsNone(err)

    def test_256_limit(self):
        s = Store()
        for i in range(MAX_KEYS):
            err, seq = s.set(f"k{i}", "v")
            self.assertIsNone(err)                            # all 256 writes succeed
        self.assertEqual(seq, MAX_KEYS)                       # the 256th write got seq 256
        self.assertEqual(s.set("new", "v"), (ERR_FULL, None))  # the 257th new key is rejected
        self.assertEqual(s.count(), MAX_KEYS)
        self.assertIsNone(s.get("new"))

    def test_update_while_full(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "old")
        err, seq = s.set("k0", "new")
        self.assertIsNone(err)                             # an existing key can be updated when full
        self.assertEqual(seq, MAX_KEYS + 1)                # an update also gets a new seq
        self.assertEqual(s.get("k0"), "new")
        self.assertEqual(s.count(), MAX_KEYS)              # still 256: an update adds no entry

    def test_snapshot_is_a_copy(self):
        s = Store()
        s.set("k1", "a")
        snapshot_copy = s.snapshot()                                       # [(1, "k1", "a")]
        snapshot_copy.append,(2, "k2", "b")                                # changing the copy must not affect the store
        self.assertEqual(s.count(), 1)
        self.assertIsNone(s.get("k2"))                             # the appended entry exists only in the copy

    def test_concurrent_capacity(self):
        # 300 threads add different new keys at the same time: exactly 256 OK and 44 ERR FULL
        for _ in range(20):                                # the race does not show every time, so repeat
            s = Store()
            n = 300
            barrier = threading.Barrier(n)                 # release all threads together once all are ready
            results = [None] * n                          # each slot will hold an (err, seq) pair

            def worker(i):
                barrier.wait()
                results[i] = s.set(f"k{i}", "v")

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            # Split the (err, seq) pairs: all errors, and the seq of every successful write
            errors = [err for err, seq in results]
            numbers = [seq for err, seq in results if err is None]

            self.assertEqual(s.count(), MAX_KEYS)
            self.assertEqual(errors.count(None), MAX_KEYS)                    # exactly 256 writes succeeded
            self.assertEqual(errors.count(ERR_FULL), n - MAX_KEYS)            # the other 44 were rejected
            self.assertEqual(sorted(numbers), list(range(1, MAX_KEYS + 1)))  # every seq 1..256 exactly once


    # ------------------------------------------------------------------
    # Level 2: sequence numbers
    # ------------------------------------------------------------------

    def test_seq_grows_with_every_set(self):
        s = Store()
        _, seq1 = s.set("k1", "a")
        _, seq2 = s.set("k2", "b")
        _, seq3 = s.set("k1", "c")                         # an update also gets a new seq
        self.assertEqual((seq1, seq2, seq3), (1, 2, 3))

    def test_failed_set_uses_no_seq(self):
        s = Store()
        self.assertEqual(s.set("", "v"), (ERR_KEY, None))  # invalid key: rejected, no seq
        self.assertEqual(s.set("k1", ""), (ERR_VALUE, None))
        err, seq = s.set("k1", "v")
        self.assertIsNone(err)
        self.assertEqual(seq, 1)                           # the failed writes did not use up a number

    def test_failed_set_in_full_store_uses_no_seq(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.set("new", "v"), (ERR_FULL, None))
        _, seq = s.set("k0", "guncel")                     # next successful write
        self.assertEqual(seq, MAX_KEYS + 1)                # 257, not 258: ERR FULL used no number

    def test_snapshot_list_of_triples(self):
        s = Store()
        s.set("k1", "a")
        s.set("k2", "b")
        self.assertEqual(s.snapshot(), [(1, "k1", "a"), (2, "k2", "b")])   # (seq, key, value), ordered by seq

    # ------------------------------------------------------------------
    # Level 2: apply_replicated (used by a backup for REPL and SYNC)
    # ------------------------------------------------------------------

    def test_apply_new_key_is_written(self):
        s = Store()
        self.assertIsNone(s.apply_replicated("a", "first", 5))
        self.assertEqual(s.get("a"), "first")
        self.assertEqual(s.snapshot(), [(5, "a", "first")])  # keeps the primary's seq, not a local one

    def test_apply_old_seq_is_ignored(self):
        s = Store()
        s.apply_replicated("a", "first", 5)
        self.assertIsNone(s.apply_replicated("a", "old", 3))   # ignored, but still not an error
        self.assertEqual(s.get("a"), "first")
        self.assertEqual(s.snapshot(), [(5, "a", "first")])

    def test_apply_same_seq_is_ignored(self):
        # The same message can arrive twice (REPL and SYNC, or a retried REPL)
        s = Store()
        s.apply_replicated("a", "first", 5)
        self.assertIsNone(s.apply_replicated("a", "same", 5))
        self.assertEqual(s.get("a"), "first")

    def test_apply_newer_seq_is_applied(self):
        s = Store()
        s.apply_replicated("a", "first", 5)
        self.assertIsNone(s.apply_replicated("a", "new", 9))
        self.assertEqual(s.get("a"), "new")
        self.assertEqual(s.snapshot(), [(9, "a", "new")])
        self.assertEqual(s.count(), 1)                     # an update adds no entry

    def test_apply_messages_in_reverse_order(self):
        # REPL 8 may overtake REPL 7 on the network; the newer value must win either way
        s = Store()
        s.apply_replicated("a", "eight", 8)
        s.apply_replicated("a", "seven", 7)
        self.assertEqual(s.get("a"), "eight")

    def test_apply_new_key_in_full_store(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.apply_replicated("new", "v", 1000), ERR_FULL)
        self.assertEqual(s.count(), MAX_KEYS)
        self.assertIsNone(s.get("new"))

    def test_apply_update_in_full_store(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "old")
        self.assertIsNone(s.apply_replicated("k0", "new", 1000))   # existing key: allowed when full
        self.assertEqual(s.get("k0"), "new")
        self.assertEqual(s.count(), MAX_KEYS)


class TestLamportStore(unittest.TestCase):
    """Level 4: Store(node_index, stride) numbers writes with a Lamport clock."""

    def test_default_like_level1_3(self):
        s = Store()
        self.assertEqual([s.set(f"k{i}", "v")[1] for i in range(5)], [1, 2, 3, 4, 5])

    def test_stride16_node_index2(self):
        s = Store(node_index=2, stride=16)
        seqs = [s.set(f"k{i}", "v")[1] for i in range(5)]
        self.assertEqual(seqs, [18, 34, 50, 66, 82])               # clock 1..5, times 16, plus 2
        self.assertTrue(all(seq % 16 == 2 for seq in seqs))

    def test_lamport_larger_after_seen_seq(self):
        # The example of section 3.1: a server that has seen a write must number its next write higher
        s = Store(node_index=1, stride=16)
        s.set("a", "v")                                           # seq 17, clock 1
        self.assertIsNone(s.apply_replicated("b", "x", 1601))     # seen: clock 1601 // 16 = 100
        err, seq = s.set("c", "v")
        self.assertIsNone(err)
        self.assertGreater(seq, 1601)
        self.assertEqual(seq, 101 * 16 + 1)
        self.assertEqual(seq % 16, 1)

    def test_lamport_ignored_message_advances_clock_too(self):
        s = Store(node_index=0, stride=16)
        s.apply_replicated("k", "new", 9000)
        s.apply_replicated("k", "old", 4800)                     # ignored (older), but still "seen"
        _, seq = s.set("x", "v")
        self.assertGreater(seq, 9000)

    def test_lamport_advances_clock_in_full_store_too(self):
        s = Store(node_index=0, stride=16)
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.apply_replicated("new", "v", 99_000), ERR_FULL)
        _, seq = s.set("k0", "guncel")                            # update is allowed when full
        self.assertGreater(seq, 99_000)

    def test_different_node_index_never_same_seq(self):
        a, b = Store(node_index=0, stride=16), Store(node_index=1, stride=16)
        seqs = []
        # Interleave local writes and replication in both directions, as two owners would
        for i in range(300):
            writer, other = (a, b) if i % 3 else (b, a)
            _, seq = writer.set(f"k{i % 40}", f"v{i}")
            seqs.append(seq)
            if i % 2:
                other.apply_replicated(f"k{i % 40}", f"v{i}", seq)
        self.assertEqual(len(seqs), len(set(seqs)))               # never the same seq twice
        self.assertTrue(all(seq % 16 in (0, 1) for seq in seqs))

    def test_two_owners_write_same_key_later_seen_wins(self):
        # Owner writes 120 times, the backup sees them all; then the backup writes once.
        owner, backup = Store(node_index=0, stride=16), Store(node_index=2, stride=16)
        for i in range(120):
            _, seq = owner.set("k", f"old{i}")
            backup.apply_replicated("k", f"old{i}", seq)
        _, new_seq = backup.set("k", "new")                      # written while the owner is down
        owner.apply_replicated("k", "new", new_seq)              # owner recovers via SYNC
        self.assertEqual(owner.get("k"), "new")                  # the newer write wins

    def test_invalid_parameters(self):
        for node_index, stride in [(0, 0), (-1, 16), (16, 16), (1, 1)]:
            with self.subTest(node_index=node_index, stride=stride):
                with self.assertRaises(ValueError):
                    Store(node_index=node_index, stride=stride)


class TestSetExUndRemove(unittest.TestCase):
    def test_set_ex_created(self):
        s = Store()
        self.assertEqual(s.set_ex("k1", "a"), (None, 1, True))    # new key
        self.assertEqual(s.set_ex("k1", "b"), (None, 2, False))   # update
        self.assertEqual(s.set_ex("", "x"), (ERR_KEY, None, False))
        self.assertEqual(s.set_ex("k2", ""), (ERR_VALUE, None, False))

    def test_set_ex_full(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.set_ex("new", "v"), (ERR_FULL, None, False))
        self.assertEqual(s.set_ex("k0", "guncel")[2], False)

    def test_set_and_set_ex_share_the_counter(self):
        s = Store(node_index=3, stride=16)
        self.assertEqual(s.set("a", "v"), (None, 19))
        self.assertEqual(s.set_ex("b", "v"), (None, 35, True))
        self.assertEqual(s.set("c", "v"), (None, 51))

    def test_remove_if_seq_deletes_on_match(self):
        s = Store()
        _, seq, created = s.set_ex("k1", "v")
        self.assertTrue(created)
        self.assertTrue(s.remove_if_seq("k1", seq))
        self.assertIsNone(s.get("k1"))
        self.assertEqual(s.count(), 0)

    def test_remove_if_seq_keeps_newer_write(self):
        s = Store()
        _, first, _ = s.set_ex("k1", "first")
        s.set("k1", "newer")                                  # another write got in between
        self.assertFalse(s.remove_if_seq("k1", first))
        self.assertEqual(s.get("k1"), "newer")
        # The same holds when the newer write came by replication
        _, mine, _ = s.set_ex("k2", "mine")
        s.apply_replicated("k2", "baskasi", mine + 1)
        self.assertFalse(s.remove_if_seq("k2", mine))
        self.assertEqual(s.get("k2"), "baskasi")

    def test_remove_if_seq_missing_key(self):
        s = Store()
        self.assertFalse(s.remove_if_seq("missing", 1))

    def test_remove_frees_a_slot(self):
        # A rolled-back write must give its slot back (capacity stays honest)
        s = Store()
        for i in range(MAX_KEYS - 1):
            s.set(f"k{i}", "v")
        _, seq, _ = s.set_ex("last", "v")
        self.assertEqual(s.set("extra", "v")[0], ERR_FULL)
        s.remove_if_seq("last", seq)
        self.assertIsNone(s.set("extra", "v")[0])


if __name__ == "__main__":
    unittest.main()