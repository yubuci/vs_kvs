"""server/store.py için birim testleri.

Çalıştırma (depo kökünden):
    python -m unittest tests.test_store -v
"""

import threading
import unittest

from common.protocol import ERR_FULL, ERR_KEY, ERR_VALUE, MAX_KEYS, MAX_KEY_LEN, MAX_VALUE_LEN
from server.store import Store


class TestStore(unittest.TestCase):
    def test_set_get(self):
        s = Store()
        err, seq = s.set("k1", "merhaba dünya") 
        self.assertIsNone(err)                            
        self.assertEqual(seq, 1)                         
        self.assertEqual(s.get("k1"), "merhaba dünya")    
        self.assertEqual(s.count(), 1)

    def test_olmayan_key(self):
        self.assertIsNone(Store().get("yok"))

    def test_guncelleme_sayiyi_artirmaz(self):
        s = Store()
        s.set("k1", "a")
        s.set("k1", "b")
        self.assertEqual(s.get("k1"), "b")
        self.assertEqual(s.count(), 1)

    def test_gecersiz_key_ve_value(self):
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
        self.assertEqual(s.count(), 0)   # hatalı istek hiçbir şey yazmamalı

    def test_sinir_degerleri_gecerli(self):
        s = Store()
        err, seq = s.set("a" * MAX_KEY_LEN, "x" * MAX_VALUE_LEN)
        self.assertIsNone(err)

    def test_256_siniri(self):
        s = Store()
        for i in range(MAX_KEYS):
            err, seq = s.set(f"k{i}", "v")
            self.assertIsNone(err)                            # all 256 writes succeed
        self.assertEqual(seq, MAX_KEYS)                       # the 256th write got seq 256
        self.assertEqual(s.set("yeni", "v"), (ERR_FULL, None))  # the 257th new key is rejected
        self.assertEqual(s.count(), MAX_KEYS)
        self.assertIsNone(s.get("yeni"))

    def test_doluyken_guncelleme(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "eski")
        err, seq = s.set("k0", "yeni")
        self.assertIsNone(err)                             # an existing key can be updated when full
        self.assertEqual(seq, MAX_KEYS + 1)                # an update also gets a new seq
        self.assertEqual(s.get("k0"), "yeni")
        self.assertEqual(s.count(), MAX_KEYS)              # still 256: an update adds no entry

    def test_snapshot_kopyadir(self):
        s = Store()
        s.set("k1", "a")
        kopya = s.snapshot()                                       # [(1, "k1", "a")]
        kopya.append,(2, "k2", "b")                                # changing the copy must not affect the store
        self.assertEqual(s.count(), 1)
        self.assertIsNone(s.get("k2"))                             # the appended entry exists only in the copy

    def test_eszamanli_kapasite(self):
        # 300 threads add different new keys at the same time: exactly 256 OK and 44 ERR FULL
        for _ in range(20):                                # the race does not show every time, so repeat
            s = Store()
            n = 300
            bariyer = threading.Barrier(n)                 # release all threads together once all are ready
            sonuclar = [None] * n                          # each slot will hold an (err, seq) pair

            def calis(i):
                bariyer.wait()
                sonuclar[i] = s.set(f"k{i}", "v")

            threadler = [threading.Thread(target=calis, args=(i,)) for i in range(n)]
            for t in threadler:
                t.start()
            for t in threadler:
                t.join()

            # Split the (err, seq) pairs: all errors, and the seq of every successful write
            hatalar = [err for err, seq in sonuclar]
            numaralar = [seq for err, seq in sonuclar if err is None]

            self.assertEqual(s.count(), MAX_KEYS)
            self.assertEqual(hatalar.count(None), MAX_KEYS)                    # exactly 256 writes succeeded
            self.assertEqual(hatalar.count(ERR_FULL), n - MAX_KEYS)            # the other 44 were rejected
            self.assertEqual(sorted(numaralar), list(range(1, MAX_KEYS + 1)))  # every seq 1..256 exactly once


    # ------------------------------------------------------------------
    # Level 2: sequence numbers
    # ------------------------------------------------------------------

    def test_seq_her_sette_artar(self):
        s = Store()
        _, seq1 = s.set("k1", "a")
        _, seq2 = s.set("k2", "b")
        _, seq3 = s.set("k1", "c")                         # an update also gets a new seq
        self.assertEqual((seq1, seq2, seq3), (1, 2, 3))

    def test_basarisiz_set_seq_harcamaz(self):
        s = Store()
        self.assertEqual(s.set("", "v"), (ERR_KEY, None))  # invalid key: rejected, no seq
        self.assertEqual(s.set("k1", ""), (ERR_VALUE, None))
        err, seq = s.set("k1", "v")
        self.assertIsNone(err)
        self.assertEqual(seq, 1)                           # the failed writes did not use up a number

    def test_dolu_depoda_basarisiz_set_seq_harcamaz(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.set("yeni", "v"), (ERR_FULL, None))
        _, seq = s.set("k0", "guncel")                     # next successful write
        self.assertEqual(seq, MAX_KEYS + 1)                # 257, not 258: ERR FULL used no number

    def test_snapshot_uclu_liste(self):
        s = Store()
        s.set("k1", "a")
        s.set("k2", "b")
        self.assertEqual(s.snapshot(), [(1, "k1", "a"), (2, "k2", "b")])   # (seq, key, value), ordered by seq

    # ------------------------------------------------------------------
    # Level 2: apply_replicated (used by a backup for REPL and SYNC)
    # ------------------------------------------------------------------

    def test_apply_yeni_key_yazilir(self):
        s = Store()
        self.assertIsNone(s.apply_replicated("a", "ilk", 5))
        self.assertEqual(s.get("a"), "ilk")
        self.assertEqual(s.snapshot(), [(5, "a", "ilk")])  # keeps the primary's seq, not a local one

    def test_apply_eski_seq_yok_sayilir(self):
        s = Store()
        s.apply_replicated("a", "ilk", 5)
        self.assertIsNone(s.apply_replicated("a", "eski", 3))   # ignored, but still not an error
        self.assertEqual(s.get("a"), "ilk")
        self.assertEqual(s.snapshot(), [(5, "a", "ilk")])

    def test_apply_ayni_seq_yok_sayilir(self):
        # The same message can arrive twice (REPL and SYNC, or a retried REPL)
        s = Store()
        s.apply_replicated("a", "ilk", 5)
        self.assertIsNone(s.apply_replicated("a", "ayni", 5))
        self.assertEqual(s.get("a"), "ilk")

    def test_apply_yeni_seq_uygulanir(self):
        s = Store()
        s.apply_replicated("a", "ilk", 5)
        self.assertIsNone(s.apply_replicated("a", "yeni", 9))
        self.assertEqual(s.get("a"), "yeni")
        self.assertEqual(s.snapshot(), [(9, "a", "yeni")])
        self.assertEqual(s.count(), 1)                     # an update adds no entry

    def test_apply_ters_sirada_gelen_mesajlar(self):
        # REPL 8 may overtake REPL 7 on the network; the newer value must win either way
        s = Store()
        s.apply_replicated("a", "sekiz", 8)
        s.apply_replicated("a", "yedi", 7)
        self.assertEqual(s.get("a"), "sekiz")

    def test_apply_dolu_depoda_yeni_key(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.apply_replicated("yeni", "v", 1000), ERR_FULL)
        self.assertEqual(s.count(), MAX_KEYS)
        self.assertIsNone(s.get("yeni"))

    def test_apply_dolu_depoda_guncelleme(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "eski")
        self.assertIsNone(s.apply_replicated("k0", "yeni", 1000))   # existing key: allowed when full
        self.assertEqual(s.get("k0"), "yeni")
        self.assertEqual(s.count(), MAX_KEYS)


class TestLamportStore(unittest.TestCase):
    """Level 4: Store(node_index, stride) numbers writes with a Lamport clock."""

    def test_varsayilan_level1_3_gibi(self):
        s = Store()
        self.assertEqual([s.set(f"k{i}", "v")[1] for i in range(5)], [1, 2, 3, 4, 5])

    def test_stride16_node_index2(self):
        s = Store(node_index=2, stride=16)
        seqs = [s.set(f"k{i}", "v")[1] for i in range(5)]
        self.assertEqual(seqs, [18, 34, 50, 66, 82])               # clock 1..5, times 16, plus 2
        self.assertTrue(all(seq % 16 == 2 for seq in seqs))

    def test_lamport_gorulen_seqden_sonra_daha_buyuk(self):
        # The example of section 3.1: a server that has seen a write must number its next write higher
        s = Store(node_index=1, stride=16)
        s.set("a", "v")                                           # seq 17, clock 1
        self.assertIsNone(s.apply_replicated("b", "x", 1601))     # seen: clock 1601 // 16 = 100
        err, seq = s.set("c", "v")
        self.assertIsNone(err)
        self.assertGreater(seq, 1601)
        self.assertEqual(seq, 101 * 16 + 1)
        self.assertEqual(seq % 16, 1)

    def test_lamport_yok_sayilan_mesaj_da_saati_ilerletir(self):
        s = Store(node_index=0, stride=16)
        s.apply_replicated("k", "yeni", 9000)
        s.apply_replicated("k", "eski", 4800)                     # ignored (older), but still "seen"
        _, seq = s.set("x", "v")
        self.assertGreater(seq, 9000)

    def test_lamport_dolu_depoda_da_saati_ilerletir(self):
        s = Store(node_index=0, stride=16)
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.apply_replicated("yeni", "v", 99_000), ERR_FULL)
        _, seq = s.set("k0", "guncel")                            # update is allowed when full
        self.assertGreater(seq, 99_000)

    def test_farkli_node_index_ayni_seq_uretmez(self):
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

    def test_iki_sahip_ayni_keyi_yazinca_sonra_gorulen_kazanir(self):
        # Owner writes 120 times, the backup sees them all; then the backup writes once.
        owner, backup = Store(node_index=0, stride=16), Store(node_index=2, stride=16)
        for i in range(120):
            _, seq = owner.set("k", f"eski{i}")
            backup.apply_replicated("k", f"eski{i}", seq)
        _, new_seq = backup.set("k", "yeni")                      # written while the owner is down
        owner.apply_replicated("k", "yeni", new_seq)              # owner recovers via SYNC
        self.assertEqual(owner.get("k"), "yeni")                  # the newer write wins

    def test_gecersiz_parametreler(self):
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

    def test_set_ex_dolu(self):
        s = Store()
        for i in range(MAX_KEYS):
            s.set(f"k{i}", "v")
        self.assertEqual(s.set_ex("yeni", "v"), (ERR_FULL, None, False))
        self.assertEqual(s.set_ex("k0", "guncel")[2], False)

    def test_set_ve_set_ex_ayni_numarayi_paylasir(self):
        s = Store(node_index=3, stride=16)
        self.assertEqual(s.set("a", "v"), (None, 19))
        self.assertEqual(s.set_ex("b", "v"), (None, 35, True))
        self.assertEqual(s.set("c", "v"), (None, 51))

    def test_remove_if_seq_eslesirse_siler(self):
        s = Store()
        _, seq, created = s.set_ex("k1", "v")
        self.assertTrue(created)
        self.assertTrue(s.remove_if_seq("k1", seq))
        self.assertIsNone(s.get("k1"))
        self.assertEqual(s.count(), 0)

    def test_remove_if_seq_araya_yeni_yazma_girdiyse_silmez(self):
        s = Store()
        _, first, _ = s.set_ex("k1", "ilk")
        s.set("k1", "daha yeni")                                  # another write got in between
        self.assertFalse(s.remove_if_seq("k1", first))
        self.assertEqual(s.get("k1"), "daha yeni")
        # The same holds when the newer write came by replication
        _, mine, _ = s.set_ex("k2", "benim")
        s.apply_replicated("k2", "baskasi", mine + 1)
        self.assertFalse(s.remove_if_seq("k2", mine))
        self.assertEqual(s.get("k2"), "baskasi")

    def test_remove_if_seq_olmayan_key(self):
        s = Store()
        self.assertFalse(s.remove_if_seq("yok", 1))

    def test_remove_yer_acar(self):
        # A rolled-back write must give its slot back (capacity stays honest)
        s = Store()
        for i in range(MAX_KEYS - 1):
            s.set(f"k{i}", "v")
        _, seq, _ = s.set_ex("son", "v")
        self.assertEqual(s.set("fazla", "v")[0], ERR_FULL)
        s.remove_if_seq("son", seq)
        self.assertIsNone(s.set("fazla", "v")[0])


if __name__ == "__main__":
    unittest.main()