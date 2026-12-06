"""Unit tests for server/repair.py (ViewManager): no network, fake replicator (plan 7, Aşama A).

What is checked:
    - initial view: ownership is exactly the Level 4 one
    - view [a, b]: every key is owned by a and b (3 servers, N = 2)
    - repair_push sends only to owners that are NEW, never to itself
    - an old view_id gets ERR STALE and changes nothing
    - ERR FULL from the other owner is counted and the repair goes on
    - propose: order of the VIEW messages, view_id rule, nothing sent without a change
    - rejoin: SYNCING while pulling, only from the members of the view
    - retries after a failed REPL; integration with server.execute (WRONG_NODE follows the view)

Run (from the repository root):
    python -m unittest tests.test_repair -v
"""

import threading
import unittest

from common.protocol import ERR_UNKNOWN, RESP_OK, parse_line
from common.ring import make_owners
from server.repair import ViewManager
from server.replication import DOWN, FULL, OK, SKIPPED
from server.server import Node, execute, replica_settings
from server.store import Store

HOST = "127.0.0.1"
PORTS = [5000, 5001, 5002]
A, B, C = (f"{HOST}:{p}" for p in PORTS)
KEYS = [f"k{i}" for i in range(200)]    # < MAX_KEYS (256): every key fits in one store


def config(mode="ring"):
    return {"placement": mode, "vnodes": 50, "replicas": 2,
            "servers": [{"host": HOST, "port": p} for p in PORTS]}


class FakeReplicator:
    """Records every REPL; answers from `script` (function (key, addr, attempt) -> result)."""

    def __init__(self, script=None):
        self.calls = []                      # (seq, key, value, addr)
        self.alive = []                      # mark_alive calls
        self.script = script or (lambda key, addr, attempt: OK)
        self._attempts = {}
        self._lock = threading.Lock()

    def replicate(self, seq, key, value, targets=None):
        result = {}
        for addr in targets:
            with self._lock:
                n = self._attempts.get((key, addr), 0)
                self._attempts[(key, addr)] = n + 1
                self.calls.append((seq, key, value, addr))
            result[addr] = self.script(key, addr, n)
        return result

    def mark_alive(self, host, port):
        self.alive.append((host, port))


class FakeSend:
    """Stands in for the network when the leader sends VIEW."""

    def __init__(self, answer=RESP_OK):
        self.sent = []
        self.answer = answer

    def __call__(self, addr, line):
        self.sent.append((addr[1], line))
        return self.answer


def make_view_manager(port=5000, mode="ring", script=None, recover=None, keys=()):
    """A ViewManager of the 3-server cluster, like SelfHealing builds it (no settle pause)."""
    rs = replica_settings(config(mode), HOST, port, 2)
    node = Node(Store(node_index=rs["node_index"], stride=16), self_id=rs["self_id"],
                ports=rs["ports"], owners=rs["owners"], addrs=rs["addrs"])
    for k in keys:
        node.store.set(k, f"v_{k}")
    rep = FakeReplicator(script)
    send = FakeSend()
    calls = []

    def fake_recover(peers, my_port, store):
        calls.append((sorted(peers), my_port, node.ready))     # ready as seen DURING the pull
        return {p: 0 for p in peers}

    vm = ViewManager(node, port, PORTS, mode, 50, rep, send=send,
                     recover=recover or fake_recover, settle=0, retry_pause=0)
    vm.recover_calls = calls
    return vm, node, rep, send


def view(view_id, *ports):
    return parse_line(f"VIEW {view_id} " + ",".join(str(p) for p in ports))


class TestOwners(unittest.TestCase):
    def test_baslangic_view_level4_ile_ayni(self):
        for mode in ("ring", "modn"):
            vm, node, _, _ = make_view_manager(mode=mode)
            level4 = make_owners(mode, [A, B, C], 2, 50)
            self.assertEqual(vm.view(), (0, PORTS))
            for k in KEYS:
                self.assertEqual(vm.owners(k), level4(k), (mode, k))

    def test_iki_sunuculu_view_her_key_ikisinde(self):
        for mode in ("ring", "modn"):
            vm, _, _, _ = make_view_manager(mode=mode)
            self.assertEqual(vm.handle_view(view(1001, 5000, 5001)), RESP_OK)
            self.assertEqual(vm.view(), (1001, [5000, 5001]))
            for k in KEYS:
                self.assertEqual(sorted(vm.owners(k)), [A, B], (mode, k))
            vm.wait_idle()

    def test_tek_sunucu_kalinca_tek_sahip(self):
        vm, _, _, _ = make_view_manager()
        vm.handle_view(view(1001, 5000))
        self.assertTrue(all(vm.owners(k) == [A] for k in KEYS))
        vm.wait_idle()

    def test_yalnizca_dusenin_keyleri_tasiniyor(self):
        # Consistent hashing: a key that did not live on 5002 keeps exactly its owners
        vm, _, _, _ = make_view_manager()
        before = {k: vm.owners(k) for k in KEYS}
        vm.handle_view(view(1001, 5000, 5001))
        for k in KEYS:
            if C not in before[k]:
                self.assertEqual(vm.owners(k), before[k], k)
        vm.wait_idle()

    def test_view_tam_geri_donunce_level4(self):
        vm, _, _, _ = make_view_manager()
        level4 = make_owners("ring", [A, B, C], 2, 50)
        vm.handle_view(view(1001, 5000, 5001))
        vm.handle_view(view(1002, 5000, 5001, 5002))
        self.assertTrue(all(vm.owners(k) == level4(k) for k in KEYS))
        vm.wait_idle()


class TestHandleView(unittest.TestCase):
    def test_eski_view_id_stale_ve_degisiklik_yok(self):
        vm, node, rep, _ = make_view_manager(keys=KEYS)
        vm.handle_view(view(2001, 5000, 5001))
        vm.wait_idle()
        calls, count = len(rep.calls), node.store.count()
        self.assertEqual(vm.handle_view(view(1005, 5000, 5002)), "ERR STALE 2001")
        self.assertEqual(vm.handle_view(view(2001, 5000, 5002)), "ERR STALE 2001")  # same id, other members
        vm.wait_idle()
        self.assertEqual(vm.view(), (2001, [5000, 5001]))
        self.assertEqual((len(rep.calls), node.store.count()), (calls, count))

    def test_ayni_view_iki_kez_ok_ve_onarim_yok(self):
        vm, _, rep, _ = make_view_manager(keys=KEYS)
        self.assertEqual(vm.handle_view(view(1001, 5000, 5001)), RESP_OK)
        vm.wait_idle()
        calls = len(rep.calls)
        self.assertEqual(vm.handle_view(view(1001, 5001, 5000)), RESP_OK)   # order does not matter
        vm.wait_idle()
        self.assertEqual(len(rep.calls), calls)

    def test_bilinmeyen_port(self):
        vm, _, _, _ = make_view_manager()
        self.assertEqual(vm.handle_view(view(1001, 5000, 6000)), ERR_UNKNOWN)
        self.assertEqual(vm.view(), (0, PORTS))

    def test_view_onarimi_arka_planda_baslatiyor(self):
        vm, _, rep, _ = make_view_manager(keys=KEYS)
        vm.handle_view(view(1001, 5000, 5001))
        vm.wait_idle()
        self.assertTrue(rep.calls)
        self.assertEqual({c[3] for c in rep.calls}, {(HOST, 5001)})
        self.assertEqual(vm.last_repair["view_id"], 1001)
        self.assertEqual(vm.last_repair["sent"], len(rep.calls))


class TestRepairPush(unittest.TestCase):
    def test_yalnizca_eksik_yeni_sahiplere_kendine_degil(self):
        vm, node, rep, _ = make_view_manager(keys=KEYS)
        old, new = make_owners("ring", [A, B, C], 2, 50), make_owners("ring", [A, B], 2, 50)
        stats = vm.repair_push(PORTS, [5000, 5001])
        expected = [(k, n) for k in KEYS for n in new(k) if n != A and n not in old(k)]
        self.assertTrue(expected)                                   # the test means something
        self.assertEqual(sorted((c[1], f"{HOST}:{c[3][1]}") for c in rep.calls), sorted(expected))
        self.assertNotIn((HOST, 5000), {c[3] for c in rep.calls})
        self.assertEqual(stats, {"sent": len(expected), "full": 0, "down": 0})

    def test_kayitli_seq_ile_gonderiyor(self):
        vm, node, rep, _ = make_view_manager(keys=KEYS)
        vm.repair_push(PORTS, [5000, 5001])
        seqs = {key: seq for seq, key, _ in node.store.snapshot()}
        for seq, key, value, _addr in rep.calls:
            self.assertEqual((seq, value), (seqs[key], f"v_{key}"))

    def test_degisiklik_yoksa_hic_gonderim_yok(self):
        vm, _, rep, _ = make_view_manager(keys=KEYS)
        self.assertEqual(vm.repair_push(PORTS, PORTS), {"sent": 0, "full": 0, "down": 0})
        self.assertEqual(rep.calls, [])

    def test_err_full_sayiliyor_onarim_durmuyor(self):
        full_keys = set(KEYS[::3])
        vm, _, rep, _ = make_view_manager(
            keys=KEYS, script=lambda key, addr, n: FULL if key in full_keys else OK)
        new_owner_keys = {k for k in KEYS if B in make_owners("ring", [A, B], 2, 50)(k)
                          and B not in make_owners("ring", [A, B, C], 2, 50)(k)}
        stats = vm.repair_push(PORTS, [5000, 5001])
        self.assertEqual(stats["full"], len(new_owner_keys & full_keys))
        self.assertEqual(stats["sent"], len(new_owner_keys - full_keys))
        self.assertEqual({c[1] for c in rep.calls}, new_owner_keys)    # every key was tried

    def test_geri_katilana_kendi_keyleri_gidiyor(self):
        # 5002 comes back: we send it the keys it owns in the full view
        vm, _, rep, _ = make_view_manager(keys=KEYS)
        vm.handle_view(view(1001, 5000, 5001))
        vm.wait_idle()
        rep.calls.clear()
        vm.handle_view(view(1002, 5000, 5001, 5002))
        vm.wait_idle()
        full = make_owners("ring", [A, B, C], 2, 50)
        expected = {k for k in KEYS if C in full(k)}
        self.assertEqual({c[1] for c in rep.calls}, expected)
        self.assertEqual({c[3] for c in rep.calls}, {(HOST, 5002)})
        self.assertIn((HOST, 5002), rep.alive)                 # it was "behind" while down


class TestRetry(unittest.TestCase):
    def test_basarisiz_repl_viewdaki_hedefe_tekrar(self):
        vm, _, rep, _ = make_view_manager(
            keys=KEYS, script=lambda key, addr, n: DOWN if n == 0 else OK)
        vm.handle_view(view(1001, 5000, 5001))
        vm.wait_idle()
        self.assertEqual(vm.last_repair["down"], 0)
        self.assertGreater(vm.last_repair["sent"], 0)
        self.assertIn((HOST, 5001), rep.alive)

    def test_viewdan_cikan_hedefe_tekrar_yok(self):
        vm, _, rep, _ = make_view_manager(keys=KEYS, script=lambda key, addr, n: SKIPPED)
        stats = vm.repair_push(PORTS, [5000, 5001])
        self.assertEqual(stats["sent"], 0)
        self.assertEqual(stats["down"], len(rep.calls))
        # With retries: 5001 is no longer in the current view, so it is not marked alive / retried
        vm.handle_view(view(1001, 5000))
        vm.wait_idle()
        rep.calls.clear()
        rep.alive.clear()
        stats = vm._repair(PORTS, [5000, 5001])
        self.assertEqual(rep.alive, [])
        self.assertEqual(stats["down"], 0)              # given up: the target left the view
        self.assertTrue(all(c[3] == (HOST, 5001) for c in rep.calls))


class TestPropose(unittest.TestCase):
    def test_degisiklik_yoksa_gonderim_yok(self):
        vm, _, _, send = make_view_manager()
        self.assertEqual(vm.propose([5000, 5001, 5002], 1), {})    # initial view is never re-sent
        self.assertEqual(send.sent, [])
        self.assertEqual(vm.view(), (0, PORTS))

    def test_yeni_view_ve_view_id_kurali(self):
        vm, _, _, send = make_view_manager()
        result = vm.propose([5000, 5001], 3)
        self.assertEqual(vm.view(), (3001, [5000, 5001]))
        self.assertEqual(send.sent, [(5001, "VIEW 3001 5000,5001")])
        self.assertEqual(result, {5001: RESP_OK})
        vm.propose([5000], 3)
        self.assertEqual(vm.view(), (3002, [5000]))
        vm.propose([5000, 5001], 3)                                  # same term: counter grows
        self.assertEqual(vm.view()[0], 3003)
        vm.wait_idle()

    def test_once_mevcut_uyeler_en_son_yeni_katilan(self):
        vm, _, _, send = make_view_manager(port=5001)
        vm.propose([5001, 5000], 2)                                   # 5002 down
        send.sent.clear()
        vm.propose([5002, 5000, 5001], 2)                             # 5002 back
        self.assertEqual([p for p, _ in send.sent], [5000, 5002])
        self.assertEqual(send.sent[-1][1], "VIEW 2002 5000,5001,5002")
        vm.wait_idle()

    def test_kendini_her_zaman_ekliyor_bilinmeyeni_atiyor(self):
        vm, _, _, _ = make_view_manager()
        vm.propose([5001, 7777], 1)
        self.assertEqual(vm.view(), (1001, [5000, 5001]))
        vm.wait_idle()

    def test_yeni_leader_ayni_uyeleri_bir_kez_duyurur(self):
        vm, _, _, send = make_view_manager()
        vm.propose([5000, 5001], 2)
        send.sent.clear()
        self.assertEqual(vm.propose([5000, 5001], 2), {})           # same term: nothing
        vm.propose([5000, 5001], 4)                                  # new leader, higher term
        self.assertEqual(send.sent, [(5001, "VIEW 4001 5000,5001")])
        self.assertEqual(vm.propose([5000, 5001], 4), {})
        vm.wait_idle()

    def test_view_id_hic_kuculmuyor(self):
        vm, _, _, _ = make_view_manager()
        vm.handle_view(view(5003, 5000, 5001))
        vm.propose([5000], 2)                                         # stale leader: term 2 < 5
        self.assertEqual(vm.view(), (5004, [5000]))
        vm.wait_idle()

    def test_cevap_vermeyen_uye_propose_durdurmuyor(self):
        vm, _, _, send = make_view_manager()
        send.answer = None
        self.assertEqual(vm.propose([5000, 5001], 1), {5001: None})
        self.assertEqual(vm.view(), (1001, [5000, 5001]))
        vm.wait_idle()


class TestRejoin(unittest.TestCase):
    def test_viewa_geri_alinan_syncing_sonra_ready(self):
        vm, node, _, _ = make_view_manager(port=5002)
        vm.handle_view(view(1001, 5000, 5001))                        # we were out (false alarm)
        vm.wait_idle()
        self.assertEqual(vm.recover_calls, [])
        vm.handle_view(view(1002, 5000, 5001, 5002))
        vm.wait_idle()
        self.assertEqual(vm.recover_calls, [([(HOST, 5000), (HOST, 5001)], 5002, False)])
        self.assertTrue(node.ready)

    def test_yeniden_baslayan_sunucu_view0_ile_tam_view_alinca(self):
        # A restarted process has view 0 (it cannot see that it was out); the first full view
        # means: the others had a view without us meanwhile
        vm, node, _, _ = make_view_manager(port=5002)
        vm.handle_view(view(2002, 5000, 5001, 5002))
        self.assertFalse(node.ready)                                  # at once, before the pull
        vm.wait_idle()
        self.assertEqual(len(vm.recover_calls), 1)
        self.assertTrue(node.ready)

    def test_ilk_arizada_hayatta_kalan_rejoin_yapmiyor(self):
        vm, node, _, _ = make_view_manager(port=5000)
        vm.handle_view(view(1001, 5000, 5001))
        self.assertTrue(node.ready)
        vm.wait_idle()
        self.assertEqual(vm.recover_calls, [])

    def test_yalnizca_viewdaki_eslerden_ceker(self):
        vm, _, _, _ = make_view_manager(port=5002)
        vm.handle_view(view(1001, 5000))
        vm.handle_view(view(1002, 5000, 5002))
        vm.wait_idle()
        self.assertEqual(vm.recover_calls[-1][0], [(HOST, 5000)])

    def test_rejoin_hata_olsa_da_ready(self):
        def broken(peers, port, store):
            raise RuntimeError("boom")
        vm, node, _, _ = make_view_manager(port=5002, recover=broken)
        with self.assertRaises(RuntimeError):
            vm.rejoin()
        self.assertTrue(node.ready)                                   # never stuck in SYNCING


class TestServerIntegration(unittest.TestCase):
    """ViewManager behind server.execute, as SelfHealing connects it (node.owners = views.owners)."""

    def setUp(self):
        self.vm, self.node, self.rep, _ = make_view_manager(port=5002)
        self.node.views = self.vm
        self.node.owners = self.vm.owners
        self.node.healing = True

    def tearDown(self):
        self.vm.wait_idle()

    def test_view_hook_uzerinden(self):
        self.assertEqual(execute(self.node, "VIEW 1001 5000,5001"), RESP_OK)
        self.assertEqual(execute(self.node, "VIEW 1000 5000,5002"), "ERR STALE 1001")

    def test_view_disindaki_sunucu_wrong_node_ilk_sahip(self):
        execute(self.node, "VIEW 1001 5000,5001")
        owners = make_owners("ring", [A, B], 2, 50)
        for k in KEYS[:50]:
            self.assertEqual(execute(self.node, f"GET {k}"),
                             f"ERR WRONG_NODE {owners(k)[0].rsplit(':', 1)[1]}")

    def test_yeni_sahip_repl_kabul_ediyor(self):
        # 5002 is not an owner of key in the full view; after "5001 down" it is
        full = make_owners("ring", [A, B, C], 2, 50)
        key = next(k for k in KEYS if full(k) == [A, B])
        self.assertTrue(execute(self.node, f"REPL 17 {key} x").startswith("ERR WRONG_NODE"))
        execute(self.node, "VIEW 1001 5000,5002")
        self.assertEqual(execute(self.node, f"REPL 17 {key} x"), RESP_OK)
        self.assertEqual(execute(self.node, f"GET {key}"), "VALUE x")


if __name__ == "__main__":
    unittest.main()
