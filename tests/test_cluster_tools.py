"""Level 4 küme yardımcıları: stop_server, restart_server, wait_synced, --replicas.

Gerçek sunucularla (Level 3 kümesi; stop/restart Level 4'e özel değil) ve wait_synced
için, ERR SYNCING diyen sahte bir sunucuyla sınanır.

Çalıştırma (depo kökünden; ~10 sn):
    python -m unittest tests.test_cluster_tools -v
"""

import json
import os
import socket
import tempfile
import threading
import time
import unittest

from client.client import KVClient, KVError
from common.protocol import ENCODING, encode_line, read_line
from common.ring import make_placement, node_id
from scripts.start_cluster import (
    ERR_SYNCING, ClusterError, build_command, restart_server, start_cluster, stop_cluster,
    stop_server, wait_synced, write_shard_config,
)
from tests.test_sharding_cluster import HOST, free_ports, port_of


class FakeSyncingServer:
    """GET'e komut dosyasındaki gibi cevap veren sunucu.

    answer(key, n) -> cevap satırı; n, o ana kadar gelen GET sayısı.
    Her bağlantı ayrı thread'de (wait_synced birden çok kez bağlanabilir).
    """

    def __init__(self, answer):
        self.answer = answer
        self.count = 0
        self.lock = threading.Lock()
        self.sock = socket.socket()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((HOST, 0))
        self.sock.listen(8)
        self.sock.settimeout(0.2)
        self.port = self.sock.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn):
        try:
            reader = conn.makefile("r", encoding=ENCODING, newline="\n")
            while True:
                line = read_line(reader)
                if line is None:
                    return
                with self.lock:
                    n = self.count
                    self.count += 1
                conn.sendall(encode_line(self.answer(line.split(" ")[1], n)))
        except OSError:
            pass
        finally:
            conn.close()

    def close(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self.sock.close()


class TestWaitSynced(unittest.TestCase):
    def fake(self, answer):
        srv = FakeSyncingServer(answer)
        self.addCleanup(srv.close)
        return srv

    def test_syncing_bitince_true(self):
        # İlk 15 GET ERR SYNCING, sonra NOT_FOUND
        srv = self.fake(lambda key, n: ERR_SYNCING if n < 15 else "NOT_FOUND")
        t0 = time.monotonic()
        self.assertTrue(wait_synced(HOST, srv.port, timeout=5))
        self.assertGreaterEqual(srv.count, 16)
        self.assertLess(time.monotonic() - t0, 4)

    def test_sahibi_olmadigi_keyleri_atlar(self):
        # probe0..probe2 bu sunucunun değil (WRONG_NODE); probe3'ün sahibi ve hazır
        seen = []
        def answer(key, n):
            seen.append(key)
            return "ERR WRONG_NODE 5001" if key in ("probe0", "probe1", "probe2") else "NOT_FOUND"
        srv = self.fake(answer)
        self.assertTrue(wait_synced(HOST, srv.port, timeout=2))
        self.assertEqual(seen, ["probe0", "probe1", "probe2", "probe3"])

    def test_wrong_node_syncing_sanilmaz(self):
        # WRONG_NODE "hazır" demek DEĞİL: probe3 hâlâ SYNCING ise beklemeye devam
        def answer(key, n):
            if key != "probe3":
                return "ERR WRONG_NODE 5001"
            return ERR_SYNCING if n < 10 else "VALUE x"
        srv = self.fake(answer)
        self.assertTrue(wait_synced(HOST, srv.port, timeout=5))
        self.assertGreaterEqual(srv.count, 11)

    def test_hic_bitmezse_false(self):
        srv = self.fake(lambda key, n: ERR_SYNCING)
        t0 = time.monotonic()
        self.assertFalse(wait_synced(HOST, srv.port, timeout=0.6))
        self.assertLess(time.monotonic() - t0, 2.0)

    def test_hicbirinin_sahibi_degil_true(self):
        srv = self.fake(lambda key, n: "ERR WRONG_NODE 5001")
        self.assertTrue(wait_synced(HOST, srv.port, timeout=2, probes=8))
        self.assertEqual(srv.count, 8)

    def test_sunucu_kapali_false(self):
        port = free_ports(1)[0]
        self.assertFalse(wait_synced(HOST, port, timeout=0.5))


class TestBuildCommandReplicas(unittest.TestCase):
    def test_replicas_komut_satirina(self):
        server = {"host": HOST, "port": 5000}
        cmd = build_command(server, [server], False, cluster_file="x.json", replicas=2)
        self.assertEqual(cmd[-2:], ["--replicas", "2"])

    def test_replicas_yoksa_eklenmez(self):
        server = {"host": HOST, "port": 5000}
        cmd = build_command(server, [server], False, cluster_file="x.json")
        self.assertNotIn("--replicas", cmd)

    def test_write_shard_config_replicas(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "c.json")
            servers = [{"host": HOST, "port": 5000}]
            write_shard_config(path, servers)
            with open(path, encoding="utf-8") as f:
                self.assertNotIn("replicas", json.load(f))      # Level 3 dosyası değişmedi
            write_shard_config(path, servers, replicas=2)
            with open(path, encoding="utf-8") as f:
                self.assertEqual(json.load(f)["replicas"], 2)


class TestStopRestart(unittest.TestCase):
    """Gerçek 3 sunuculu Level 3 kümesi."""

    def setUp(self):
        self.ports = free_ports(3)
        self.servers = [{"host": HOST, "port": p} for p in self.ports]
        self.tmp = tempfile.TemporaryDirectory()
        self.cluster_file = os.path.join(self.tmp.name, "cluster.json")
        write_shard_config(self.cluster_file, self.servers)
        self.running = start_cluster(self.servers, cluster_file=self.cluster_file, quiet=True)
        self.place = make_placement("ring", [node_id(HOST, p) for p in self.ports], 50)

    def tearDown(self):
        stop_cluster(self.running)
        self.tmp.cleanup()

    def owned_key(self, port):
        """Sahibi port olan bir key."""
        return next(f"k{i}" for i in range(1000) if port_of(self.place(f"k{i}")) == port)

    def ask(self, port, line):
        with KVClient(HOST, port, timeout=1.0) as c:
            return c.send_command(line)

    def test_durdurulan_sunucuya_ulasilamaz_digerleri_calisir(self):
        a, b, _ = self.ports
        stop_server(self.running, a)
        with self.assertRaises(KVError):
            self.ask(a, "STATS")
        self.assertEqual(self.ask(b, "STATS"), "STATS 0")
        self.assertEqual(len(self.running), 3)               # liste değişmedi

    def test_yeniden_baslatma_ayni_ayarlarla_bos_depo(self):
        a = self.ports[0]
        key = self.owned_key(a)
        other = self.owned_key(self.ports[1])
        self.assertEqual(self.ask(a, f"SET {key} v"), "OK")
        old_pid = dict((s["port"], p) for s, p in self.running)[a].pid

        stop_server(self.running, a)
        proc = restart_server(self.running, a, quiet=True)

        self.assertNotEqual(proc.pid, old_pid)
        self.assertIs(dict((s["port"], p) for s, p in self.running)[a], proc)   # listede yenisi
        self.assertEqual(self.ask(a, f"GET {key}"), "NOT_FOUND")    # bellek: veri gitti
        # Aynı --cluster ile açıldı: başkasının key'ine hâlâ WRONG_NODE diyor
        self.assertEqual(self.ask(a, f"GET {other}"), f"ERR WRONG_NODE {self.ports[1]}")
        self.assertTrue(wait_synced(HOST, a, timeout=2))         # Level 3: SYNCING yok

    def test_calisan_sunucu_yeniden_baslatilamaz(self):
        with self.assertRaises(ClusterError):
            restart_server(self.running, self.ports[0], quiet=True)

    def test_bilinmeyen_port(self):
        with self.assertRaises(ClusterError):
            stop_server(self.running, 1)

    def test_iki_kez_durdurmak_zararsiz(self):
        stop_server(self.running, self.ports[2])
        stop_server(self.running, self.ports[2])

    def test_stop_cluster_yeniden_baslatilani_da_kapatir(self):
        a = self.ports[0]
        stop_server(self.running, a)
        proc = restart_server(self.running, a, quiet=True)
        stop_cluster(self.running)
        self.assertIsNotNone(proc.poll())

    def test_log_dosyasina_eklenir(self):
        # Ayrı küme: log_dir ile başlat, yeniden başlatınca eski log silinmemeli
        stop_cluster(self.running)
        ports = free_ports(3)
        servers = [{"host": HOST, "port": p} for p in ports]
        write_shard_config(self.cluster_file, servers)
        log_dir = os.path.join(self.tmp.name, "logs")
        self.running = start_cluster(servers, cluster_file=self.cluster_file, log_dir=log_dir)
        path = os.path.join(log_dir, f"{ports[0]}.log")
        time.sleep(0.3)
        stop_server(self.running, ports[0])
        size_before = os.path.getsize(path)
        restart_server(self.running, ports[0], log_dir=log_dir)
        stop_cluster(self.running)
        self.assertGreater(size_before, 0)
        self.assertGreater(os.path.getsize(path), size_before)


if __name__ == "__main__":
    unittest.main()
