"""Unit tests for server/server.py: address parsing, execute() with roles, serve().

Run (from the repository root):
    python -m unittest tests.test_server -v
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

from client.client import KVClient
from common.protocol import (
    ERR_FULL, ERR_KEY, ERR_UNKNOWN, MAX_KEYS, RESP_END, encode_line, format_sync, parse_entry,
)
from common.config import ConfigError, load_shard_config
from common.ring import HashRing, modn_node_for
from server.heartbeat import FailureDetector
from server.server import (
    ROLE_BACKUP, ROLE_PRIMARY, Node, PendingViews, SelfHealing, cluster_settings,
    execute, handle_client, parse_addr, parse_peers, replica_settings, serve,
)
from server.store import Store

HOST = "127.0.0.1"


class FakeReplicator:
    """Records replicate() and mark_alive() calls instead of sending anything."""

    def __init__(self, peers=()):
        self.calls = []
        self.alive_calls = []
        self._peers = list(peers)

    def replicate(self, seq, key, value):
        self.calls.append((seq, key, value))

    def mark_alive(self, host, port):
        self.alive_calls.append((host, port))

    def status(self):
        return {addr: "alive" for addr in self._peers}


def free_port():
    """Return a port that is free right now."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind((HOST, 0))
    port = s.getsockname()[1]
    s.close()
    return port


class TestParseAddr(unittest.TestCase):
    def test_gecerli(self):
        self.assertEqual(parse_addr("127.0.0.1:5001"), ("127.0.0.1", 5001))   # port is an int
        self.assertEqual(parse_addr("localhost:80"), ("localhost", 80))

    def test_gecersiz(self):
        for metin in ["bozuk", "127.0.0.1", "127.0.0.1:", "127.0.0.1:abc", ""]:
            with self.subTest(metin=metin):
                with self.assertRaises(ValueError):
                    parse_addr(metin)

    def test_peers(self):
        self.assertEqual(parse_peers("127.0.0.1:5001,127.0.0.1:5002"),
                         [("127.0.0.1", 5001), ("127.0.0.1", 5002)])
        self.assertEqual(parse_peers(" 127.0.0.1:5001 , 127.0.0.1:5002, "),   # spaces, trailing comma
                         [("127.0.0.1", 5001), ("127.0.0.1", 5002)])
        self.assertEqual(parse_peers(""), [])
        with self.assertRaises(ValueError):
            parse_peers("127.0.0.1:5001,bozuk")


class TestExecuteRolsuz(unittest.TestCase):
    """Without a role the server behaves exactly like Level 1."""

    def setUp(self):
        self.node = Node(Store())

    def test_set_get_stats(self):
        self.assertEqual(execute(self.node, "SET k1 merhaba dünya"), "OK")
        self.assertEqual(execute(self.node, "GET k1"), "VALUE merhaba dünya")
        self.assertEqual(execute(self.node, "GET yok"), "NOT_FOUND")
        self.assertEqual(execute(self.node, "STATS"), "STATS 1")

    def test_hatalar(self):
        self.assertEqual(execute(self.node, "SET  bos_key"), ERR_KEY)
        self.assertEqual(execute(self.node, "HELLO"), ERR_UNKNOWN)
        self.assertEqual(execute(self.node, "STATS"), "STATS 0")     # nothing was written

    def test_dolu_depo(self):
        for i in range(MAX_KEYS):
            self.assertEqual(execute(self.node, f"SET k{i} v"), "OK")
        self.assertEqual(execute(self.node, "SET yeni v"), ERR_FULL)
        self.assertEqual(execute(self.node, "SET k0 guncel"), "OK")  # update is still allowed


class TestExecutePrimary(unittest.TestCase):
    def setUp(self):
        self.rep = FakeReplicator()
        self.node = Node(Store(), role=ROLE_PRIMARY, replicator=self.rep)

    def test_basarili_set_kopyalanir(self):
        self.assertEqual(execute(self.node, "SET k1 merhaba dünya"), "OK")
        self.assertEqual(execute(self.node, "SET k2 x"), "OK")
        self.assertEqual(execute(self.node, "SET k1 yeni"), "OK")
        # one REPL per successful SET, with the seq the store assigned
        self.assertEqual(self.rep.calls, [(1, "k1", "merhaba dünya"), (2, "k2", "x"), (3, "k1", "yeni")])

    def test_basarisiz_set_kopyalanmaz(self):
        self.assertEqual(execute(self.node, "SET  bos_key"), ERR_KEY)
        for i in range(MAX_KEYS):
            execute(self.node, f"SET k{i} v")
        self.rep.calls.clear()
        self.assertEqual(execute(self.node, "SET yeni v"), ERR_FULL)
        self.assertEqual(self.rep.calls, [])                         # nothing written, nothing replicated

    def test_okuma_kopyalanmaz(self):
        execute(self.node, "SET k1 v")
        self.rep.calls.clear()
        execute(self.node, "GET k1")
        execute(self.node, "STATS")
        self.assertEqual(self.rep.calls, [])


class TestExecuteBackup(unittest.TestCase):
    def setUp(self):
        self.node = Node(Store(), role=ROLE_BACKUP, primary=(HOST, 5000))

    def test_client_set_reddedilir(self):
        self.assertEqual(execute(self.node, "SET k1 v"), "ERR NOT_PRIMARY 5000")
        self.assertEqual(execute(self.node, "STATS"), "STATS 0")     # nothing was written

    def test_repl_uygulanir(self):
        self.assertEqual(execute(self.node, "REPL 7 k1 merhaba dünya"), "OK")
        self.assertEqual(execute(self.node, "GET k1"), "VALUE merhaba dünya")   # reads work on a backup
        self.assertEqual(self.node.store.snapshot(), [(7, "k1", "merhaba dünya")])

    def test_eski_repl_ok_ama_yazilmaz(self):
        execute(self.node, "REPL 8 k1 sekiz")
        self.assertEqual(execute(self.node, "REPL 7 k1 yedi"), "OK")  # old seq: ignored, still OK
        self.assertEqual(execute(self.node, "GET k1"), "VALUE sekiz")

    def test_dolu_backup_err_full(self):
        for i in range(MAX_KEYS):
            execute(self.node, f"REPL {i + 1} k{i} v")
        self.assertEqual(execute(self.node, "REPL 999 yeni v"), ERR_FULL)

    def test_bozuk_repl(self):
        self.assertEqual(execute(self.node, "REPL abc k1 v"), ERR_UNKNOWN)   # checked by parse_line
        self.assertEqual(execute(self.node, "REPL 7"), ERR_KEY)

    def test_sync_backupta_reddedilir(self):
        self.assertEqual(execute(self.node, "SYNC 5001"), ERR_UNKNOWN)


class TestYanlisRol(unittest.TestCase):
    """REPL is only for backups, SYNC only for the primary."""

    def test_rolsuz_sunucu(self):
        node = Node(Store())
        self.assertEqual(execute(node, "REPL 1 k1 v"), ERR_UNKNOWN)
        self.assertEqual(execute(node, "SYNC 5001"), ERR_UNKNOWN)
        self.assertEqual(execute(node, "STATS"), "STATS 0")

    def test_primary_repl_kabul_etmez(self):
        node = Node(Store(), role=ROLE_PRIMARY, replicator=FakeReplicator())
        self.assertEqual(execute(node, "REPL 1 k1 v"), ERR_UNKNOWN)
        self.assertEqual(execute(node, "STATS"), "STATS 0")


class TestSyncPrimary(unittest.TestCase):
    """handle_client sends SYNC to serve_sync on a primary (multi-line answer)."""

    def test_sync_tum_depoyu_gonderir_ve_mark_alive_cagirir(self):
        rep = FakeReplicator(peers=[(HOST, 5001)])
        node = Node(Store(), role=ROLE_PRIMARY, replicator=rep)
        execute(node, "SET k1 merhaba dünya")
        execute(node, "SET k2 x")

        server_side, client_side = socket.socketpair()
        t = threading.Thread(target=handle_client, args=(server_side, (HOST, 40000), node), daemon=True)
        t.start()
        self.addCleanup(client_side.close)

        client_side.sendall(encode_line(format_sync(5001)) + encode_line("STATS"))
        reader = client_side.makefile("r", encoding="utf-8", newline="\n")
        lines = []
        while True:
            line = reader.readline().rstrip("\n")
            lines.append(line)
            if line == RESP_END:
                break
        self.assertEqual([parse_entry(l) for l in lines[:-1]], [(1, "k1", "merhaba dünya"), (2, "k2", "x")])
        self.assertEqual(rep.alive_calls, [(HOST, 5001)])        # host from the connection, port from SYNC
        self.assertEqual(reader.readline().rstrip("\n"), "STATS 2")   # the connection stays usable


# ---------------------------------------------------------------------------------------------
# Level 3: sharding (--cluster)
# ---------------------------------------------------------------------------------------------

SERVERS3 = [{"host": HOST, "port": p} for p in (5000, 5001, 5002)]
CONFIG3 = {"placement": "ring", "vnodes": 50, "servers": SERVERS3}


def sharded_node(port=5000, config=CONFIG3, **overrides):
    """A Node that belongs to the 3-server cluster in CONFIG3."""
    placement, self_id, ports, _mode, _vnodes = cluster_settings(config, HOST, port, **overrides)
    return Node(Store(), placement=placement, self_id=self_id, ports=ports)


def key_owned_by(node, owner_port, prefix="k"):
    """First key k0, k1, ... whose owner is the server on owner_port."""
    want = f"{HOST}:{owner_port}"
    return next(k for k in (f"{prefix}{i}" for i in range(10_000)) if node.placement(k) == want)


class TestShardingExecute(unittest.TestCase):
    def setUp(self):
        self.node = sharded_node(5000)

    def test_kendi_keyini_kabul_eder(self):
        key = key_owned_by(self.node, 5000)
        self.assertEqual(execute(self.node, f"SET {key} merhaba dünya"), "OK")
        self.assertEqual(execute(self.node, f"GET {key}"), "VALUE merhaba dünya")
        self.assertEqual(execute(self.node, "STATS"), "STATS 1")

    def test_baskasinin_keyi_wrong_node(self):
        for owner in (5001, 5002):
            key = key_owned_by(self.node, owner)
            self.assertEqual(execute(self.node, f"SET {key} v"), f"ERR WRONG_NODE {owner}")
            self.assertEqual(execute(self.node, f"GET {key}"), f"ERR WRONG_NODE {owner}")
        self.assertEqual(execute(self.node, "STATS"), "STATS 0")   # nothing was written

    def test_stats_kontrol_edilmez(self):
        # STATS has no key: every server answers with its own count
        for port in (5000, 5001, 5002):
            self.assertEqual(execute(sharded_node(port), "STATS"), "STATS 0")

    def test_bicim_hatasi_sahiplikten_once(self):
        key = key_owned_by(self.node, 5001)
        self.assertEqual(execute(self.node, f"SET {key}"), "ERR VALUE")          # missing value
        self.assertEqual(execute(self.node, "SET " + "x" * 17 + " v"), "ERR KEY")

    def test_her_key_tam_olarak_bir_sunucuda_kabul_edilir(self):
        nodes = {p: sharded_node(p) for p in (5000, 5001, 5002)}
        for i in range(300):
            accepted = [p for p, n in nodes.items() if execute(n, f"SET k{i} v") == "OK"]
            self.assertEqual(len(accepted), 1, f"k{i}")
            # the other two point to the one that accepted
            for p, n in nodes.items():
                if p != accepted[0]:
                    self.assertEqual(execute(n, f"GET k{i}"), f"ERR WRONG_NODE {accepted[0]}")
        self.assertEqual(sum(n.store.count() for n in nodes.values()), 300)

    def test_kumede_olmayan_sunucu_kontrol_yapmaz(self):
        node = Node(Store())                         # Level 1: no placement
        for i in range(50):
            self.assertEqual(execute(node, f"SET k{i} v"), "OK")


class TestClusterSettings(unittest.TestCase):
    def test_dosyadaki_ayarlar(self):
        placement, self_id, ports, mode, vnodes = cluster_settings(CONFIG3, HOST, 5001)
        self.assertEqual(self_id, "127.0.0.1:5001")
        self.assertEqual(ports, {"127.0.0.1:5000": 5000, "127.0.0.1:5001": 5001, "127.0.0.1:5002": 5002})
        self.assertEqual((mode, vnodes), ("ring", 50))
        ring = HashRing(list(ports))
        self.assertTrue(all(placement(f"k{i}") == ring.node_for(f"k{i}") for i in range(200)))

    def test_placement_ve_vnodes_dosyayi_gecersiz_kilar(self):
        placement, _, ports, mode, _ = cluster_settings(CONFIG3, HOST, 5000, placement="modn")
        self.assertEqual(mode, "modn")
        self.assertTrue(all(placement(f"k{i}") == modn_node_for(f"k{i}", list(ports)) for i in range(200)))

        placement, _, ports, _, vnodes = cluster_settings(CONFIG3, HOST, 5000, vnodes=1)
        self.assertEqual(vnodes, 1)
        ring = HashRing(list(ports), vnodes=1)
        self.assertTrue(all(placement(f"k{i}") == ring.node_for(f"k{i}") for i in range(200)))

    def test_kendi_adresi_listede_yok(self):
        with self.assertRaises(ValueError) as cm:
            cluster_settings(CONFIG3, HOST, 5009)
        self.assertIn("127.0.0.1:5009", str(cm.exception))

    def test_localhost_ayri_bir_dugumdur(self):
        # The node id is "host:port" as written; localhost is NOT the same text as 127.0.0.1
        with self.assertRaises(ValueError):
            cluster_settings(CONFIG3, "localhost", 5000)


class TestLoadShardConfig(unittest.TestCase):
    """load_shard_config as the server uses it (the cases --cluster relies on)."""

    def write(self, data):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(data if isinstance(data, str) else json.dumps(data))
        self.addCleanup(os.remove, path)
        return path

    def test_varsayilanlar(self):
        cfg = load_shard_config(self.write({"servers": SERVERS3}))
        self.assertEqual(cfg["placement"], "ring")
        self.assertEqual(cfg["vnodes"], 50)
        self.assertEqual(cfg["servers"], SERVERS3)

    def test_hatali_dosyalar(self):
        level2 = {"servers": [{"host": HOST, "port": 5000, "role": "primary"}]}
        for data in [level2, {"servers": []}, {"placement": "x", "servers": SERVERS3},
                     {"vnodes": 0, "servers": SERVERS3}, "{bozuk json"]:
            with self.subTest(data=data):
                with self.assertRaises(ConfigError):
                    load_shard_config(self.write(data))

    def test_dosya_yok(self):
        with self.assertRaises(ConfigError):
            load_shard_config(os.path.join(tempfile.gettempdir(), "yok_boyle_bir_dosya.json"))


class TestClusterKomutSatiri(unittest.TestCase):
    """The server must refuse to start with an invalid Level 3 command line (exit code 2)."""

    def write_config(self, data=CONFIG3):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f)
        self.addCleanup(os.remove, path)
        return path

    def run_server(self, *args):
        # Each case fails while parsing arguments, before any socket is opened
        return subprocess.run([sys.executable, "-m", "server.server", *args],
                              capture_output=True, text=True, timeout=30)

    def test_cluster_ile_role_birlikte_hata(self):
        r = self.run_server("--port", "5000", "--cluster", self.write_config(), "--role", "primary")
        self.assertEqual(r.returncode, 2)
        self.assertIn("--role", r.stderr)

    def test_kendi_adresi_listede_yoksa_acilmaz(self):
        r = self.run_server("--port", "5009", "--cluster", self.write_config())
        self.assertEqual(r.returncode, 2)
        self.assertIn("127.0.0.1:5009", r.stderr)

    def test_level2_dosyasi_reddedilir(self):
        level2 = {"servers": [{"host": HOST, "port": 5000, "role": "primary"}]}
        r = self.run_server("--port", "5000", "--cluster", self.write_config(level2))
        self.assertEqual(r.returncode, 2)
        self.assertIn("role", r.stderr)

    def test_cluster_olmadan_placement_hata(self):
        r = self.run_server("--port", "5000", "--placement", "modn")
        self.assertEqual(r.returncode, 2)
        r = self.run_server("--port", "5000", "--cluster", self.write_config(), "--vnodes", "0")
        self.assertEqual(r.returncode, 2)


# ---------------------------------------------------------------------------------------------
# Level 4: sharding + replication (replicas >= 2)
# ---------------------------------------------------------------------------------------------

class ScriptedReplicator:
    """Stands in for the Replicator: records each replicate() call and answers with a fixed result."""

    def __init__(self, result="ok"):
        self.result = result             # "ok" | "full" | "down" | "skipped" for every target
        self.calls = []

    def replicate(self, seq, key, value, targets=None):
        self.calls.append((seq, key, value, list(targets)))
        return {addr: self.result for addr in targets}


def replicated_node(port, result="ok", config=CONFIG3, replicas=2):
    """A Level 4 Node (replicas >= 2) of the 3-server cluster, with a scripted replicator."""
    rs = replica_settings(config, HOST, port, replicas)
    node = Node(Store(node_index=rs["node_index"], stride=16), replicator=ScriptedReplicator(result),
                self_id=rs["self_id"], ports=rs["ports"], owners=rs["owners"], addrs=rs["addrs"])
    return node


def key_with_owners(owners_fn, first, second, prefix="k"):
    """First key whose owner list is exactly [first, second] (ports)."""
    want = [f"{HOST}:{first}", f"{HOST}:{second}"]
    return next(k for k in (f"{prefix}{i}" for i in range(10_000)) if owners_fn(k) == want)


class TestReplicaSettings(unittest.TestCase):
    def test_ayarlar(self):
        rs = replica_settings(CONFIG3, HOST, 5001, 2)
        self.assertEqual(rs["self_id"], "127.0.0.1:5001")
        self.assertEqual(rs["node_index"], 1)                     # position in the server list
        self.assertEqual(rs["peers"], [(HOST, 5000), (HOST, 5002)])
        ring = HashRing(list(rs["ports"]))
        for i in range(300):
            self.assertEqual(rs["owners"](f"k{i}"), ring.nodes_for(f"k{i}", 2))

    def test_hatalar(self):
        for replicas in (1, 4):                                   # 1 is Level 3; 4 > 3 servers
            with self.assertRaises(ValueError):
                replica_settings(CONFIG3, HOST, 5000, replicas)
        with self.assertRaises(ValueError):
            replica_settings(CONFIG3, HOST, 5009, 2)              # not in the list
        many = {"placement": "ring", "vnodes": 50,
                "servers": [{"host": HOST, "port": 6000 + i} for i in range(17)]}
        with self.assertRaises(ValueError):
            replica_settings(many, HOST, 6000, 2)                 # more than MAX_NODES


class TestReplicatedExecute(unittest.TestCase):
    def setUp(self):
        self.nodes = {p: replicated_node(p) for p in (5000, 5001, 5002)}
        self.owners = self.nodes[5000].owners

    def test_iki_sahip_kabul_ucuncusu_wrong_node(self):
        for i in range(200):
            key = f"k{i}"
            owner_ports = [int(n.split(":")[1]) for n in self.owners(key)]
            third = ({5000, 5001, 5002} - set(owner_ports)).pop()
            for p in owner_ports:
                self.assertEqual(execute(self.nodes[p], f"SET {key} v{i}"), "OK", key)
                self.assertEqual(execute(self.nodes[p], f"GET {key}"), f"VALUE v{i}", key)
            # the third server points to the FIRST owner
            self.assertEqual(execute(self.nodes[third], f"SET {key} x"), f"ERR WRONG_NODE {owner_ports[0]}")
            self.assertEqual(execute(self.nodes[third], f"GET {key}"), f"ERR WRONG_NODE {owner_ports[0]}")
            self.assertIsNone(self.nodes[third].store.get(key))

    def test_set_diger_sahibe_repl_gonderir(self):
        key = key_with_owners(self.owners, 5000, 5002)
        node = self.nodes[5002]                                   # the backup accepts the write
        self.assertEqual(execute(node, f"SET {key} merhaba dünya"), "OK")
        [(seq, k, v, targets)] = node.replicator.calls
        self.assertEqual((k, v, targets), (key, "merhaba dünya", [(HOST, 5000)]))   # only the other owner
        self.assertEqual(seq % 16, 2)                             # numbered with this server's index

    def test_repl_yalnizca_sahiplerde_kabul(self):
        key = key_with_owners(self.owners, 5000, 5001)
        self.assertEqual(execute(self.nodes[5001], f"REPL 33 {key} kopya"), "OK")
        self.assertEqual(self.nodes[5001].store.get(key), "kopya")
        self.assertEqual(execute(self.nodes[5002], f"REPL 33 {key} kopya"), "ERR WRONG_NODE 5000")
        self.assertEqual(self.nodes[5002].store.count(), 0)
        self.assertEqual(self.nodes[5001].replicator.calls, [])   # a REPL is never forwarded

    def test_repl_lamport_saatini_ilerletir(self):
        key = key_with_owners(self.owners, 5000, 5001)
        execute(self.nodes[5001], f"REPL 1600 {key} kopya")       # seen: clock 100
        execute(self.nodes[5001], f"SET {key} yeni")
        seq = self.nodes[5001].replicator.calls[-1][0]
        self.assertGreater(seq, 1600)

    def test_bicim_hatasi_once(self):
        node = self.nodes[5000]
        self.assertEqual(execute(node, "SET " + "x" * 17 + " v"), "ERR KEY")
        self.assertEqual(execute(node, "REPL abc k1 v"), ERR_UNKNOWN)
        self.assertEqual(node.replicator.calls, [])

    def test_stats_kopyalar_dahil(self):
        for i in range(30):
            key = f"k{i}"
            port = int(self.owners(key)[0].split(":")[1])
            execute(self.nodes[port], f"SET {key} v")
            for other in self.owners(key)[1:]:                   # what REPL would do on the other owner
                execute(self.nodes[int(other.split(":")[1])], f"REPL 1 {key} v")
        # every key is counted on both of its owners: STATS shows copies, not distinct keys
        total = sum(int(execute(n, "STATS").split()[1]) for n in self.nodes.values())
        self.assertEqual(total, 2 * 30)


class TestSyncingDurumu(unittest.TestCase):
    """Level 4: toparlanma sürerken (ready = False) SET/GET -> ERR SYNCING, REPL/STATS normal."""

    def setUp(self):
        self.node = replicated_node(5000)
        self.key = key_with_owners(self.node.owners, 5000, 5001)
        self.node.ready = False

    def test_set_get_syncing(self):
        self.assertEqual(execute(self.node, f"SET {self.key} v"), "ERR SYNCING")
        self.assertEqual(execute(self.node, f"GET {self.key}"), "ERR SYNCING")
        self.assertIsNone(self.node.store.get(self.key))              # yazılmadı
        self.assertEqual(self.node.replicator.calls, [])              # kopya da gönderilmedi

    def test_repl_ve_stats_islenir(self):
        # Diğer sunucular bizi "alive" yapınca hemen REPL gönderir; kaybolmamalı
        self.assertEqual(execute(self.node, f"REPL 33 {self.key} kopya"), "OK")
        self.assertEqual(self.node.store.get(self.key), "kopya")
        self.assertEqual(execute(self.node, "STATS"), "STATS 1")

    def test_sahibi_olmadigi_key_once_wrong_node(self):
        # Sahiplik kontrolü önce: client yanlış sunucuya geldiyse doğru yere yönlensin
        other = key_with_owners(self.node.owners, 5001, 5002)
        self.assertEqual(execute(self.node, f"GET {other}"), "ERR WRONG_NODE 5001")

    def test_hazir_olunca_normal(self):
        self.node.ready = True
        self.assertEqual(execute(self.node, f"SET {self.key} v"), "OK")
        self.assertEqual(execute(self.node, f"GET {self.key}"), "VALUE v")


class TestReplicatedSetSonuclari(unittest.TestCase):
    """What the server answers depending on the other owner's result (section 3.6)."""

    def setUp(self):
        self.key = key_with_owners(replicated_node(5000).owners, 5000, 5001)

    def test_full_ve_yeni_key_geri_alinir(self):
        node = replicated_node(5000, result="full")
        self.assertEqual(execute(node, f"SET {self.key} v"), ERR_FULL)
        self.assertIsNone(node.store.get(self.key))               # rolled back: not on one copy only
        self.assertEqual(node.store.count(), 0)

    def test_full_ama_guncelleme_silinmez(self):
        node = replicated_node(5000, result="ok")
        execute(node, f"SET {self.key} eski")                    # the key exists on both owners
        node.replicator.result = "full"
        self.assertEqual(execute(node, f"SET {self.key} yeni"), "OK")
        self.assertEqual(node.store.get(self.key), "yeni")        # an update is never rolled back

    def test_down_ve_skipped_ok(self):
        for result in ("down", "skipped"):
            node = replicated_node(5000, result=result)
            self.assertEqual(execute(node, f"SET {self.key} v"), "OK", result)   # one copy for now
            self.assertEqual(node.store.get(self.key), "v")

    def test_kendi_deposu_doluysa_repl_yok(self):
        node = replicated_node(5000)
        for i in range(MAX_KEYS):
            node.store.set(f"dolu{i}", "v")
        self.assertEqual(execute(node, f"SET {self.key} v"), ERR_FULL)
        self.assertEqual(node.replicator.calls, [])               # nothing written, nothing copied


class TestReplicasKomutSatiri(unittest.TestCase):
    def write_config(self, data=CONFIG3):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f)
        self.addCleanup(os.remove, path)
        return path

    def run_server(self, *args):
        return subprocess.run([sys.executable, "-m", "server.server", *args],
                              capture_output=True, text=True, timeout=30)

    def test_gecersiz_replicas(self):
        cfg = self.write_config()
        for value in ("0", "4"):
            r = self.run_server("--port", "5000", "--cluster", cfg, "--replicas", value)
            self.assertEqual(r.returncode, 2, value)
        r = self.run_server("--port", "5000", "--replicas", "2")  # without --cluster
        self.assertEqual(r.returncode, 2)


# ---------------------------------------------------------------------------------------------
# Level 5: hook for the self-healing messages and the wiring of the three modules
# ---------------------------------------------------------------------------------------------

class FakeDetector:
    """Stands in for FailureDetector: alive() is set by the test, on_change is called by hand."""

    def __init__(self, my_port, peers, on_change):
        self.my_port, self.peers, self.on_change = my_port, list(peers), on_change
        self.up = set(self.peers)
        self.events = []

    def alive(self):
        return set(self.up)

    def start(self):
        self.events.append("detector.start")

    def stop(self):
        self.events.append("detector.stop")


class FakeElection:
    """Stands in for Election (Öğrenci2): records handle() calls, leadership set by the test."""

    def __init__(self, my_port, peers, on_leader_change):
        self.on_leader_change = on_leader_change
        self.leading = False
        self.current_term = 0
        self.requests = []
        self.events = []

    def handle(self, req):
        self.requests.append(req)
        return f"ELECTION {req.cmd}"

    def is_leader(self):
        return self.leading

    def term(self):
        return self.current_term

    def start(self):
        self.events.append("election.start")

    def stop(self):
        self.events.append("election.stop")


class FakeViews:
    """Stands in for ViewManager (Öğrenci3): records propose() and handle_view()."""

    def __init__(self, node, my_port, all_ports, mode, vnodes, replicator):
        self.args = (my_port, all_ports, mode, vnodes)
        self.level4_owners = node.owners
        self.override = None             # function key -> owners, set by a test
        self.proposals = []
        self.requests = []
        self.fail_next = False

    def owners(self, key):
        return (self.override or self.level4_owners)(key)

    def handle_view(self, req):
        self.requests.append(req)
        return "VIEWS VIEW"

    def propose(self, alive_ports, term):
        if self.fail_next:
            self.fail_next = False
            raise RuntimeError("propose failed")
        self.proposals.append((list(alive_ports), term))


PEERS3 = [(HOST, 5001), (HOST, 5002)]


def healing_node(port=5000, fakes=True):
    """A Level 5 node (replicas 2, 3 servers).

    fakes=False uses the real Election (Öğrenci2; not started, so no thread and no network)
    and PendingViews until repair.py exists.
    """
    node = replicated_node(port)
    peers = [(HOST, p) for p in (5000, 5001, 5002) if p != port]
    if fakes:
        healer = SelfHealing(node, port, peers, "ring", 50, detector_factory=FakeDetector,
                             election_factory=FakeElection, views_factory=FakeViews)
    else:
        healer = SelfHealing(node, port, peers, "ring", 50, detector_factory=FakeDetector,
                             views_factory=PendingViews)
    return node, healer


class TestL5Kanca(unittest.TestCase):
    def test_ohne_self_healing_unveraendert(self):
        node = replicated_node(5000)
        for line in ("PING 5001", "VOTE 1 5001", "LEAD 1 5001", "VIEW 1000 5000,5001", "LEADER"):
            self.assertEqual(execute(node, line), ERR_UNKNOWN, line)   # exactly Level 4
        self.assertFalse(node.healing)

    def test_ping_pong(self):
        node, _ = healing_node()
        self.assertEqual(execute(node, "PING 5001"), "PONG")
        self.assertEqual(execute(node, "ping 5001"), "PONG")            # commands are case-insensitive
        for bad in ("PING", "PING abc", "PING 0", "PING 70000", "PING 5001 x"):
            self.assertEqual(execute(node, bad), ERR_UNKNOWN, bad)

    def test_weiterleitung_an_module(self):
        node, healer = healing_node()
        self.assertEqual(execute(node, "VOTE 3 5001"), "ELECTION VOTE")
        self.assertEqual(execute(node, "LEAD 3 5001"), "ELECTION LEAD")
        self.assertEqual(execute(node, "LEADER"), "ELECTION LEADER")
        self.assertEqual(execute(node, "VIEW 3001 5000,5001"), "VIEWS VIEW")
        self.assertEqual([r.cmd for r in healer.election.requests], ["VOTE", "LEAD", "LEADER"])
        self.assertEqual([r.cmd for r in healer.views.requests], ["VIEW"])

    def test_kanca_vor_besitz_und_syncing(self):
        node, healer = healing_node()
        healer.views.override = lambda key: [f"{HOST}:5001", f"{HOST}:5002"]   # we own nothing
        node.ready = False
        self.assertEqual(execute(node, "GET k1"), "ERR WRONG_NODE 5001")       # ownership from the view
        self.assertEqual(execute(node, "PING 5001"), "PONG")                    # no key, no ownership
        self.assertEqual(execute(node, "LEADER"), "ELECTION LEADER")            # also while SYNCING

    def test_besitz_folgt_der_view(self):
        node, healer = healing_node()
        key = key_with_owners(healer.views.level4_owners, 5001, 5002)
        self.assertEqual(execute(node, f"GET {key}"), "ERR WRONG_NODE 5001")
        healer.views.override = lambda k: [f"{HOST}:5000", f"{HOST}:5001"]
        self.assertEqual(execute(node, f"GET {key}"), "NOT_FOUND")             # now we own it
        self.assertIs(node.owners.__self__, healer.views)                       # SYNC filter too

    def test_echte_wahl_und_platzhalter_views(self):
        node, healer = healing_node(fakes=False)
        self.assertEqual(type(healer.election).__name__, "Election")
        level4 = replicated_node(5000)
        for i in range(200):                                  # PendingViews: ownership as in Level 4
            self.assertEqual(node.owners(f"k{i}"), level4.owners(f"k{i}"))
        self.assertEqual(execute(node, "VIEW 1000 5000,5001"), ERR_UNKNOWN)
        self.assertEqual(healer.views.view(), (0, [5000, 5001, 5002]))
        # the real election answers through the hook
        self.assertEqual(execute(node, "LEADER"), "LEADER NONE 0")
        self.assertEqual(execute(node, "VOTE 1 5001"), "VOTE_OK 1")
        self.assertEqual(execute(node, "VOTE 1 5002"), "VOTE_NO 1")   # one vote per term
        self.assertEqual(execute(node, "LEAD 1 5001"), "OK 1")
        self.assertEqual(execute(node, "LEADER"), "LEADER 1 5001")
        self.assertFalse(healer.election.is_leader())

    def test_view_manager_parameter(self):
        _, healer = healing_node(port=5001)
        self.assertEqual(healer.views.args, (5001, [5000, 5001, 5002], "ring", 50))


class TestL5Verdrahtung(unittest.TestCase):
    def setUp(self):
        self.node, self.healer = healing_node()
        self.healer.start()
        self.addCleanup(self.healer.stop)
        self.det, self.el, self.views = self.healer.detector, self.healer.election, self.healer.views

    def test_ausfall_als_leader_schlaegt_view_vor(self):
        self.el.leading, self.el.current_term = True, 4
        self.det.up = {(HOST, 5002)}
        self.det.on_change((HOST, 5001), False)
        self.healer.wait_idle()
        self.assertEqual(self.views.proposals, [([5000, 5002], 4)])   # alive peers + ourselves

    def test_ausfall_als_follower_nichts(self):
        self.det.up = {(HOST, 5002)}
        self.det.on_change((HOST, 5001), False)
        self.healer.wait_idle()
        self.assertEqual(self.views.proposals, [])

    def test_neuer_leader(self):
        self.det.up = {(HOST, 5001)}
        self.el.on_leader_change(5001, 2)          # someone else: nothing to do
        self.el.on_leader_change(None, 3)          # election running: nothing to do
        self.el.on_leader_change(5000, 3)          # we: propose once right away
        self.healer.wait_idle()
        self.assertEqual(self.views.proposals, [([5000, 5001], 3)])

    def test_reihenfolge_bleibt_und_fehler_stoppt_nicht(self):
        self.el.leading, self.el.current_term = True, 1
        self.views.fail_next = True
        with self.assertLogs("server", level="ERROR"):
            self.det.on_change((HOST, 5001), False)
            self.det.up = {(HOST, 5001), (HOST, 5002)}
            self.det.on_change((HOST, 5001), True)
            self.healer.wait_idle()
        self.assertEqual(self.views.proposals, [([5000, 5001, 5002], 1)])

    def test_start_stop(self):
        self.assertEqual(self.det.events, ["detector.start"])
        self.assertEqual(self.el.events, ["election.start"])
        self.healer.stop()
        self.assertEqual(self.el.events, ["election.start", "election.stop"])
        self.assertEqual(self.det.events, ["detector.start", "detector.stop"])
        self.assertFalse(self.healer._worker.is_alive())


class TestL5UeberDasNetz(unittest.TestCase):
    """A real server process with "self_healing": true answers PING; once killed it is reported down.

    A real process is needed: stopping serve() in-process closes only the listening socket,
    the open PING connection would keep being answered. A crash closes everything.
    """

    def test_detector_gegen_echten_serverprozess(self):
        ports = [free_port() for _ in range(3)]
        config = {"placement": "ring", "vnodes": 50, "replicas": 2, "self_healing": True,
                  "servers": [{"host": HOST, "port": p} for p in ports]}
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(config, f)
        self.addCleanup(os.remove, path)
        proc = subprocess.Popen([sys.executable, "-m", "server.server", "--port", str(ports[0]),
                                 "--cluster", path],      # self_healing from the file
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(proc.wait)
        self.addCleanup(proc.kill)
        answer = None
        for _ in range(100):                               # wait until it listens
            try:
                with KVClient(HOST, ports[0], timeout=1.0) as c:
                    answer = c.send_command("PING 4999")
                break
            except Exception:
                threading.Event().wait(0.05)
        self.assertEqual(answer, "PONG")
        changes = []
        det = FailureDetector(4999, [(HOST, ports[0])], lambda p, up: changes.append(up),
                              interval=0.1, timeout=0.2)
        det.start()
        self.addCleanup(det.stop)
        threading.Event().wait(1.0)
        self.assertEqual(changes, [])                      # answers PONG: stays up
        proc.kill()                                        # crash
        for _ in range(50):
            if changes:
                break
            threading.Event().wait(0.1)
        self.assertEqual(changes[:1], [False])


class TestSelfHealingKomutSatiri(unittest.TestCase):
    def run_server(self, *args):
        return subprocess.run([sys.executable, "-m", "server.server", *args],
                              capture_output=True, text=True, timeout=30)

    def test_ungueltige_kombinationen(self):
        fd, path = tempfile.mkstemp(suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(CONFIG3, f)
        self.addCleanup(os.remove, path)
        r = self.run_server("--port", "5000", "--self-healing")                       # no cluster
        self.assertEqual(r.returncode, 2)
        r = self.run_server("--port", "5000", "--cluster", path, "--self-healing")    # replicas 1
        self.assertEqual(r.returncode, 2)
        self.assertIn("replicas", r.stderr)


class TestServe(unittest.TestCase):
    def start(self, on_ready=None):
        """Run serve() in a background thread on a free port; stopped when the test ends."""
        port = free_port()
        stop = threading.Event()
        node = Node(Store())
        t = threading.Thread(target=serve, args=(HOST, port, node),
                             kwargs={"on_ready": on_ready, "stop_event": stop}, daemon=True)
        t.start()

        def durdur():
            stop.set()
            t.join(timeout=3)            # the accept loop notices stop_event within about 1 s

        self.addCleanup(durdur)
        return port

    def baglan(self, port):
        """Connect to the server, retrying briefly until it listens."""
        son_hata = None
        for _ in range(50):
            c = KVClient(HOST, port, timeout=2.0)
            try:
                c.connect()
                self.addCleanup(c.close)
                return c
            except Exception as e:       # not listening yet
                son_hata = e
                threading.Event().wait(0.05)
        self.fail(f"server did not start: {son_hata}")

    def test_ag_uzerinden_set_get(self):
        port = self.start()
        c = self.baglan(port)
        self.assertEqual(c.send_command("SET a 1"), "OK")
        self.assertEqual(c.send_command("GET a"), "VALUE 1")

    def test_on_ready_sirasinda_baglanti_kabul_edilir(self):
        # The start-up SYNC of a backup runs in on_ready. While it runs, the server must
        # already answer other connections (the primary sends REPL right after mark_alive).
        sonuc = {}
        bitti = threading.Event()
        port_kutusu = {}

        def on_ready():
            # Talk to OUR OWN server from inside on_ready, like the primary would
            with KVClient(HOST, port_kutusu["port"], timeout=2.0) as c:
                sonuc["cevap"] = c.send_command("STATS")
            bitti.set()

        port = free_port()
        port_kutusu["port"] = port
        stop = threading.Event()
        t = threading.Thread(target=serve, args=(HOST, port, Node(Store())),
                             kwargs={"on_ready": on_ready, "stop_event": stop}, daemon=True)
        t.start()
        self.addCleanup(lambda: (stop.set(), t.join(timeout=3)))

        self.assertTrue(bitti.wait(timeout=5), "on_ready did not finish: server was not accepting")
        self.assertEqual(sonuc["cevap"], "STATS 0")

    def test_stop_event_donguyu_bitirir(self):
        port = free_port()
        stop = threading.Event()
        t = threading.Thread(target=serve, args=(HOST, port, Node(Store())),
                             kwargs={"stop_event": stop}, daemon=True)
        t.start()
        self.baglan(port)                # the server is up
        stop.set()
        t.join(timeout=3)                # the accept loop wakes up at least once per second
        self.assertFalse(t.is_alive())


if __name__ == "__main__":
    unittest.main()