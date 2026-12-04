"""Level 4 entegrasyon testleri: gerçek 3 sunucu, sharding + replikasyon (replicas = 2).

Level 3 testleri gibi (test_sharding_cluster.py) her test kendi boş portlarını alır ve
beklenen durumu make_owners ile ÖNCEDEN hesaplar: hangi key hangi iki sunucuda, her
sunucuda kaç kayıt, kapasite dolunca tam olarak hangi key'ler reddedilir. Sunucuların
buna BİREBİR uyması beklenir.

Okumalar çoğunlukla doğrudan sunuculara (KVClient) yapılır, ShardedClient'ın failover'ı
yerine: Windows kapalı bir porta bağlanmayı ~2 sn bekletiyor; her key için önce kapalı
sahibe gitmek testi dakikalarca uzatırdı. "Ayakta kalan sahip değeri veriyor" ile "client
failover yapıp değeri alıyor" aynı şeyi gösterir; client'ın failover'ı ayrıca küçük bir
örnekle sınanır (test_client_failover_ornegi).

Çalıştırma (depo kökünden; ~30-60 sn):
    python -m unittest tests.test_replicated_cluster -v
"""

import os
import tempfile
import unittest

from client.client import KVClient, ShardedClient
from common.protocol import ERR_FULL, MAX_KEYS, RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import (
    restart_server, start_cluster, stop_cluster, stop_server, wait_synced, write_shard_config,
)
from tests.test_sharding_cluster import HOST, free_ports, port_of

VNODES = 50
N_KEYS = 250             # 3 sunucu, 2 kopya: sunucu başına ~167 kayıt, 256'nın altında
# Doğrudan sorular için cevap bekleme süresi. Okumalar kapalı sunucuya hiç gitmez, ama bir
# sahip kapalıyken YAZMA, sunucunun o sahibe REPL denemesini bekler: Windows'ta kapalı porta
# bağlanmak, Replicator'ın 1 sn'lik timeout'unu doldurur (sonra sahip "behind" olur ve sonraki
# yazmalar beklemez). Client da 1 sn bekleseydi ilk yazma cevabı yetişmezdi (Windows'ta görüldü).
TIMEOUT = 5.0


class ReplicatedClusterBase(unittest.TestCase):
    """Her test kendi kümesini açar; self.cluster() ile aynı test içinde yenisi açılabilir."""

    REPLICAS = 2

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.running = []
        self.cluster()

    def tearDown(self):
        stop_cluster(self.running)
        self.tmp.cleanup()

    def cluster(self):
        """Yeni boş portlarla yeni bir küme (varsa eskisi kapatılır)."""
        stop_cluster(self.running)
        self.ports = free_ports(3)
        servers = [{"host": HOST, "port": p} for p in self.ports]
        self.nodes = [node_id(HOST, p) for p in self.ports]
        self.owners = make_owners("ring", self.nodes, self.REPLICAS, VNODES)
        self.servers = servers
        path = os.path.join(self.tmp.name, "cluster.json")
        write_shard_config(path, servers, replicas=self.REPLICAS)
        self.running = start_cluster(servers, cluster_file=path, quiet=True)
        for p in self.ports:
            self.assertTrue(wait_synced(HOST, p), f"{p} açılışta toparlanmayı bitirmedi")

    # --- yardımcılar --------------------------------------------------------------

    def ask(self, port, line):
        with KVClient(HOST, port, timeout=TIMEOUT) as c:
            return c.send_command(line)

    def owner_ports(self, key):
        return [port_of(n) for n in self.owners(key)]

    def write(self, keys, value_of=lambda k: f"v_{k}"):
        """Her key'i ilk sahibine yazar. Dönüş: {key: cevap}."""
        return {k: self.ask(self.owner_ports(k)[0], f"SET {k} {value_of(k)}") for k in keys}

    def predicted_counts(self, keys):
        counts = {p: 0 for p in self.ports}
        for k in keys:
            for p in self.owner_ports(k):
                counts[p] += 1
        return counts

    def unreadable(self, keys, down, value_of=lambda k: f"v_{k}"):
        """Kapalı olmayan sahiplerin HİÇBİRİ doğru değeri vermeyen key'ler."""
        lost = []
        for k in keys:
            alive = [p for p in self.owner_ports(k) if p not in down]
            if not any(self.ask(p, f"GET {k}") == f"VALUE {value_of(k)}" for p in alive):
                lost.append(k)
        return lost


class TestReplicatedCluster(ReplicatedClusterBase):

    def test_her_key_tam_olarak_iki_sahipte(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.assertEqual(set(self.write(keys).values()), {RESP_OK})
        for k in keys:
            owners = self.owner_ports(k)
            self.assertEqual(len(set(owners)), 2)
            for p in owners:
                self.assertEqual(self.ask(p, f"GET {k}"), f"VALUE v_{k}", f"{k} sahibi {p}'de yok")
            third = next(p for p in self.ports if p not in owners)
            self.assertEqual(self.ask(third, f"GET {k}"), f"ERR WRONG_NODE {owners[0]}")

    def test_stats_tahminle_birebir(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        expected = self.predicted_counts(keys)
        actual = {p: int(self.ask(p, "STATS").split()[1]) for p in self.ports}
        self.assertEqual(actual, expected)
        self.assertEqual(sum(actual.values()), 2 * N_KEYS)      # STATS kopya sayar

    def test_yedege_yazilan_da_kopyalanir(self):
        # İki sahip de yazma kabul eder (3.1); yedeğe yazılan key ilk sahibe REPL ile gider
        keys = [f"y{i}" for i in range(40)]
        for k in keys:
            self.assertEqual(self.ask(self.owner_ports(k)[1], f"SET {k} v_{k}"), RESP_OK)
        for k in keys:
            self.assertEqual(self.ask(self.owner_ports(k)[0], f"GET {k}"), f"VALUE v_{k}")

    def test_bir_sunucu_kapaliyken_hicbir_key_kaybolmaz(self):
        # Hedef: 0 (Level 3'te ~%33). Her sunucu için ayrı, taze küme.
        keys = [f"k{i}" for i in range(N_KEYS)]
        for i in range(3):
            with self.subTest(kapali=i):
                if i:
                    self.cluster()
                self.write(keys)
                down = self.ports[i]
                stop_server(self.running, down)
                self.assertEqual(self.unreadable(keys, {down}), [])

    def test_iki_sunucu_kapaliyken_kayip_tahminle_birebir(self):
        # İki sahibi birden kapalı olan key'ler okunamaz; tam olarak onlar (N = 2 tek arızaya dayanır)
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        down = set(self.ports[:2])
        for p in down:
            stop_server(self.running, p)
        expected = [k for k in keys if set(self.owner_ports(k)) <= down]
        self.assertEqual(self.unreadable(keys, down), expected)
        self.assertGreater(len(expected), 0)

    def test_kapasite_dolunca_tek_kopyada_key_kalmaz(self):
        # Sırayla yaz; bir sahibi dolu olan key ERR FULL almalı ve hiçbir yerde kalmamalı.
        # Hangi key'lerin kabul edileceği make_owners ile birebir tahmin edilir.
        keys = [f"f{i}" for i in range(600)]
        counts = {p: 0 for p in self.ports}
        expected = {}
        for k in keys:
            owners = self.owner_ports(k)
            if any(counts[p] >= MAX_KEYS for p in owners):
                expected[k] = ERR_FULL
            else:
                expected[k] = RESP_OK
                for p in owners:
                    counts[p] += 1
        self.assertIn(ERR_FULL, expected.values())              # bu test gerçekten doluyor
        self.assertEqual(self.write(keys), expected)
        for k in keys:
            for p in self.owner_ports(k):
                got = self.ask(p, f"GET {k}")
                if expected[k] == RESP_OK:
                    self.assertEqual(got, f"VALUE v_{k}", f"{k} {p}'de eksik")
                else:
                    self.assertEqual(got, "NOT_FOUND", f"reddedilen {k} {p}'de kalmış")
        self.assertEqual({p: int(self.ask(p, "STATS").split()[1]) for p in self.ports}, counts)

    def test_client_failover_ornegi(self):
        # Küçük bir örnekle ShardedClient: ilk sahibi kapalı key'ler yedekten okunur
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        down = self.ports[0]
        stop_server(self.running, down)
        sample = [k for k in keys if self.owner_ports(k)[0] == down][:5]
        self.assertEqual(len(sample), 5)
        with ShardedClient(self.servers, "ring", VNODES, replicas=2, timeout=TIMEOUT) as c:
            for k in sample:
                self.assertEqual(c.send_command(f"GET {k}"), f"VALUE v_{k}")
                self.assertEqual(port_of(c.last_server()), self.owner_ports(k)[1])


class TestRecovery(ReplicatedClusterBase):
    """Yeniden başlayan sunucu toparlanır (recover_from_peers + ERR SYNCING)."""

    def restart(self, port):
        restart_server(self.running, port, quiet=True)
        self.assertTrue(wait_synced(HOST, port), f"{port} toparlanmayı bitirmedi")

    def test_yeniden_baslayan_sunucu_keylerini_geri_alir(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        a = self.ports[0]
        stop_server(self.running, a)
        self.restart(a)
        mine = [k for k in keys if a in self.owner_ports(k)]
        for k in mine:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE v_{k}")
        # Başkalarının key'leriyle dolmadı: tam olarak kendi kayıtları
        self.assertEqual(self.ask(a, "STATS"), f"STATS {len(mine)}")

    def test_kapaliyken_yazilan_key_geri_gelince_sahipte(self):
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        a = self.ports[0]
        stop_server(self.running, a)
        mine = [k for k in keys if a in self.owner_ports(k)]
        new = [f"n{i}" for i in range(200) if a in self.owner_ports(f"n{i}")][:20]
        other = lambda k: next(p for p in self.owner_ports(k) if p != a)
        for k in mine[:20]:                                     # güncelleme
            self.assertEqual(self.ask(other(k), f"SET {k} yeni_{k}"), RESP_OK)
        for k in new:                                           # yeni key
            self.assertEqual(self.ask(other(k), f"SET {k} v_{k}"), RESP_OK)
        self.restart(a)
        for k in mine[:20]:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE yeni_{k}")
        for k in new:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE v_{k}")

    def test_lamport_toparlanmadan_sonraki_yazma_kazanir(self):
        # Sahip kapalıyken yedeğe yazılır; sahip dönünce sahibe yazılan DAHA YENİ değer
        # yedekte de kazanmalı. Sahibin saati toparlanırken ilerlemezse, yeni yazmanın seq'i
        # küçük kalır ve yedek onu "eski" sanıp atar (Lamport saati tam bunu önler).
        k = next(f"l{i}" for i in range(500) if self.owner_ports(f"l{i}")[0] == self.ports[0])
        a, b = self.owner_ports(k)
        for i in range(30):                                     # yedeğin saatini ilerlet
            self.ask(b, f"SET {k} eski{i}")
        stop_server(self.running, a)
        self.assertEqual(self.ask(b, f"SET {k} kapaliyken"), RESP_OK)
        self.restart(a)
        self.assertEqual(self.ask(a, f"GET {k}"), "VALUE kapaliyken")
        self.assertEqual(self.ask(a, f"SET {k} son"), RESP_OK)
        self.assertEqual(self.ask(a, f"GET {k}"), "VALUE son")
        self.assertEqual(self.ask(b, f"GET {k}"), "VALUE son")

    def test_her_sunucu_sirayla_kapanip_doner(self):
        # Üç sunucu sırayla çöküp dönüyor; her adımda hiçbir key kaybolmuyor, en sonda
        # her sunucu tahmin edilen sayıda kayıt taşıyor (toparlanma eksiksiz)
        keys = [f"k{i}" for i in range(N_KEYS)]
        self.write(keys)
        for p in self.ports:
            stop_server(self.running, p)
            self.assertEqual(self.unreadable(keys, {p}), [])
            self.restart(p)
        expected = self.predicted_counts(keys)
        self.assertEqual({p: int(self.ask(p, "STATS").split()[1]) for p in self.ports}, expected)

    def test_tek_sahibi_kalan_key_kopyasini_geri_kazanir(self):
        # a kapalıyken yazılan key yalnızca b'de; a dönünce b kapanırsa key a'dan okunmalı
        a = self.ports[0]
        stop_server(self.running, a)
        keys = [f"t{i}" for i in range(300) if a in self.owner_ports(f"t{i}")][:20]
        for k in keys:
            other = next(p for p in self.owner_ports(k) if p != a)
            self.assertEqual(self.ask(other, f"SET {k} v_{k}"), RESP_OK)
        self.restart(a)
        for p in self.ports[1:]:
            stop_server(self.running, p)
        for k in keys:
            self.assertEqual(self.ask(a, f"GET {k}"), f"VALUE v_{k}")


class TestReplicasBir(ReplicatedClusterBase):
    """replicas = 1: Level 3 ile aynı davranış (REPL yok, SYNC yok)."""

    REPLICAS = 1

    def test_key_yalnizca_sahibinde(self):
        keys = [f"k{i}" for i in range(100)]
        self.write(keys)
        self.assertEqual(sum(int(self.ask(p, "STATS").split()[1]) for p in self.ports), 100)

    def test_yeniden_baslayan_sunucu_bos_ve_hemen_hazir(self):
        keys = [f"k{i}" for i in range(100)]
        self.write(keys)
        a = self.ports[0]
        stop_server(self.running, a)
        restart_server(self.running, a, quiet=True)
        self.assertEqual(self.ask(a, "STATS"), "STATS 0")       # Level 3: toparlanma yok
        k = next(k for k in keys if self.owner_ports(k)[0] == a)
        self.assertEqual(self.ask(a, f"GET {k}"), "NOT_FOUND")  # ERR SYNCING değil


if __name__ == "__main__":
    unittest.main()
