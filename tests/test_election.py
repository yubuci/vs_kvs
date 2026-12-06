"""server/election.py için testler (Level 5, Raft-lite seçim).

Çoğu test AĞSIZ ve BEKLEMESİZ: üç Election nesnesi sahte bir saat ve sahte bir ağ (Sim) ile
çalışır. Mesajlar doğrudan karşı tarafın handle()'ına gider; saat elle ilerletilir. Böylece 100
farklı rastgele senaryo bir saniyenin altında biter ve her çalıştırmada aynı sonucu verir.
En sondaki sınıf (TestTcp) aynı şeyi gerçek TCP ve gerçek saatle bir kez dener.

Çalıştırma (depo kökünden):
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

# Rastgele senaryolarda leader'lar sık sık düşüp çekiliyor; WARNING satırları test çıktısını
# boğmasın. ERROR'lar (ör. "aynı term'de ikinci leader") yine görünür.
logging.getLogger("election").setLevel(logging.ERROR)

HOST = "127.0.0.1"
PORTS = (5000, 5001, 5002)
RANGE = (1.5, 3.0)          # plandaki seçim süresi aralığı (sn)
HB = 0.5                    # plandaki heartbeat aralığı (sn)
STEP = 0.01                 # sahte saatin adımı (sn)


class Sim:
    """Sahte saat + sahte ağ ile N sunuculuk küme.

    down: kapalı portlar (mesaj almaz, göndermez, tick çalışmaz).
    cut:  {(a, b), ...} yönlü kopuk bağlantılar (ağ bölünmesi için).
    leaders_seen: {term: {leader_port, ...}} her adımda kim kendini leader sanıyor.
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
            return None                               # ulaşılamadı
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
        """condition() doğru olana kadar ilerle; geçen süreyi döndür (limit aşılırsa None)."""
        start = self.now
        while self.now - start < limit:
            if condition():
                return self.now - start
            self.step()
        return None

    def leaders(self):
        """Açık olup kendini leader sanan sunucular."""
        return [p for p, n in self.nodes.items() if p not in self.down and n.is_leader()]

    def one_leader(self):
        """Tam bir leader var ve açık olan herkes onu biliyor mu? Öyleyse onun portu."""
        leaders = self.leaders()
        if len(leaders) != 1:
            return None
        known = {self.nodes[p].leader() for p in self.nodes if p not in self.down}
        return leaders[0] if known == {leaders[0]} else None


class TestBaslangic(unittest.TestCase):

    def test_ilk_durum(self):
        node = Election(5000, [(HOST, 5001)], send=lambda peer, line: None, clock=lambda: 0.0)
        self.assertEqual((node.state(), node.term(), node.leader()), (FOLLOWER, 0, None))
        self.assertEqual(parse_leader(node.handle(parse_line("LEADER"))), (0, None))

    def test_tam_olarak_bir_leader_secilir(self):
        sim = Sim(seed=1)
        took = sim.run_until(lambda: sim.one_leader() is not None, 10)
        self.assertIsNotNone(took)
        self.assertLessEqual(took, RANGE[1] + 0.2)       # ilk seçim süresi dolunca hemen
        leader = sim.one_leader()
        terms = {n.term() for n in sim.nodes.values()}
        self.assertEqual(len(terms), 1)                  # herkes aynı term'de
        for p, node in sim.nodes.items():
            self.assertEqual(parse_leader(node.handle(parse_line("LEADER")))[1], leader)

    def test_leader_kalici(self):
        # Kimse düşmezse leader 20 sn boyunca değişmez, term artmaz (heartbeat seçimi bastırır)
        sim = Sim(seed=2)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        leader, term = sim.one_leader(), sim.nodes[PORTS[0]].term()
        sim.run(20)
        self.assertEqual(sim.one_leader(), leader)
        self.assertEqual({n.term() for n in sim.nodes.values()}, {term})

    def test_on_leader_change_bir_kez(self):
        sim = Sim(seed=3)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        leader, term = sim.one_leader(), sim.nodes[PORTS[0]].term()
        sim.run(5)
        for p in PORTS:
            self.assertEqual(sim.changes[p], [(leader, term)], f"sunucu {p}")


class TestGuvenlik(unittest.TestCase):
    """Raft'ın seçim güvenliği: aynı term'de iki leader HİÇBİR ZAMAN yok."""

    def test_100_rastgele_senaryo(self):
        rng = random.Random(42)
        for seed in range(100):
            with self.subTest(seed=seed):
                sim = Sim(seed=seed, timeout_range=(0.3, 0.6), heartbeat=0.1)   # kısa: daha çok seçim
                for _ in range(8):
                    sim.run(rng.uniform(0.2, 1.5))
                    leaders = sim.leaders()
                    if leaders and rng.random() < 0.7:
                        sim.down.add(rng.choice(leaders))           # leader'ı düşür
                    elif sim.down and rng.random() < 0.6:
                        sim.down.discard(rng.choice(sorted(sim.down)))   # birini geri getir
                    if len(sim.down) > 1:                           # en fazla bir sunucu kapalı
                        sim.down.discard(min(sim.down))
                for term, ports in sim.leaders_seen.items():
                    self.assertEqual(len(ports), 1, f"term {term}: {ports}")

    def test_es_zamanli_adaylar(self):
        # Üçü de AYNI süreyle başlarsa (en kötü durum) yine en fazla bir leader / term; sonunda biri kazanır
        sim = Sim(seed=0)
        for node in sim.nodes.values():
            node._rng = random.Random(7)                 # hepsi aynı sayı dizisi -> aynı süreler
        sim.run(30)
        for term, ports in sim.leaders_seen.items():
            self.assertEqual(len(ports), 1, f"term {term}: {ports}")


class TestLeaderDusunce(unittest.TestCase):

    def setUp(self):
        self.sim = Sim(seed=5)
        self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        self.old = self.sim.one_leader()
        self.old_term = self.sim.nodes[self.old].term()

    def test_yeni_leader_secilir(self):
        self.sim.down.add(self.old)
        took = self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        self.assertIsNotNone(took)
        # Son LEAD'den sonra en geç RANGE[1] içinde aday olunur, seçim aynı adımda biter
        self.assertLessEqual(took, RANGE[1] + HB + 0.1)
        new = self.sim.one_leader()
        self.assertNotEqual(new, self.old)
        self.assertGreater(self.sim.nodes[new].term(), self.old_term)

    def test_takipciler_yeni_leaderi_bildirir(self):
        self.sim.down.add(self.old)
        self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        new = self.sim.one_leader()
        for p in PORTS:
            if p != self.old:
                self.assertEqual(self.sim.changes[p][-1], (new, self.sim.nodes[new].term()))

    def test_eski_leader_donunce_follower_olur(self):
        self.sim.down.add(self.old)
        self.sim.run_until(lambda: self.sim.one_leader() is not None, 10)
        new = self.sim.one_leader()
        self.sim.down.discard(self.old)
        self.sim.run(1)
        # Eski leader daha büyük term'li LEAD alır ya da ERR STALE görür -> follower
        self.assertEqual(self.sim.nodes[self.old].state(), FOLLOWER)
        self.assertEqual(self.sim.one_leader(), new)


class TestCogunluk(unittest.TestCase):

    def test_tek_basina_leader_olunamaz(self):
        # 3 sunucudan 2'si kapalı: kalan aday olur ama 2 oy toplayamaz, hiçbir zaman leader olmaz
        sim = Sim(seed=6)
        sim.down.update(PORTS[1:])
        sim.run(20)
        alone = sim.nodes[PORTS[0]]
        self.assertFalse(sim.leaders_seen)
        self.assertEqual(alone.state(), CANDIDATE)
        self.assertGreater(alone.term(), 3)               # tekrar tekrar denedi

    def test_iki_sunucu_yeter(self):
        sim = Sim(seed=7)
        sim.down.add(PORTS[2])
        self.assertIsNotNone(sim.run_until(lambda: sim.one_leader() is not None, 10))

    def test_bolunmede_azinliktaki_leader_cekilir(self):
        # Leader diğer ikisinden koparılır (iki yönde): onlar yeni leader seçer; eski leader
        # çoğunluk onayı alamadığı için en geç RANGE[1] + HB sonra kendiliğinden çekilir (check quorum)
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
        # Bölünme kalkınca eski leader yeni leader'ı tanır
        sim.cut.clear()
        sim.run(1)
        self.assertEqual(sim.one_leader(), majority_leaders[0])


class TestHandle(unittest.TestCase):
    """handle()'ın tek tek kuralları (ağ yok, tick yok)."""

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

    def test_term_basina_bir_oy(self):
        n = self.node()
        self.assertEqual(self.vote(n, 1, 5001), (True, 1))
        self.assertEqual(self.vote(n, 1, 5002), (False, 1))   # aynı term, başka aday
        self.assertEqual(self.vote(n, 1, 5001), (True, 1))    # aynı adayın tekrarı (kayıp cevap) zararsız

    def test_yeni_term_oyu_serbest_birakir(self):
        n = self.node()
        self.vote(n, 1, 5001)
        self.assertEqual(self.vote(n, 2, 5002), (True, 2))
        self.assertEqual(n.term(), 2)

    def test_eski_term_oyu_reddedilir(self):
        n = self.node(term=5)
        self.assertEqual(self.vote(n, 4, 5001), (False, 5))   # cevap güncel term'i taşır
        self.assertEqual(n.term(), 5)

    def test_eski_lead_stale(self):
        n = self.node(term=5)
        self.assertEqual(n.handle(parse_line(format_lead(4, 5001))), "ERR STALE 5")
        self.assertIsNone(n.leader())

    def test_lead_kabul_edilir(self):
        n = self.node(term=3)
        self.assertEqual(self.lead(n, 3, 5001), (True, 3))
        self.assertEqual((n.leader(), n.state()), (5001, FOLLOWER))
        self.assertEqual(parse_leader(n.handle(parse_line("LEADER"))), (3, 5001))

    def test_buyuk_termli_lead_ile_term_gecer(self):
        n = self.node(term=3)
        self.assertEqual(self.lead(n, 7, 5002), (True, 7))
        self.assertEqual((n.term(), n.leader()), (7, 5002))

    def test_aday_ayni_termli_leadi_kabul_eder(self):
        n = self.node(term=3)
        n._state, n._voted_for = CANDIDATE, 5000
        self.assertEqual(self.lead(n, 3, 5001), (True, 3))
        self.assertEqual(n.state(), FOLLOWER)

    def test_leader_buyuk_termli_lead_alinca_cekilir(self):
        changes = []
        n = Election(5000, [(HOST, 5001)], on_leader_change=lambda p, t: changes.append((p, t)),
                     send=lambda peer, line: None, clock=lambda: 0.0)
        n._term, n._state, n._leader = 4, LEADER, 5000
        self.lead(n, 5, 5001)
        self.assertEqual((n.state(), n.leader(), n.term()), (FOLLOWER, 5001, 5))
        self.assertEqual(changes[-1], (5001, 5))

    def test_bilinmeyen_komut(self):
        self.assertEqual(self.node().handle(parse_line("PING 5001")), "ERR UNKNOWN")


class TestBozukCevaplar(unittest.TestCase):

    def test_bozuk_cevap_oy_sayilmaz(self):
        # Diğer ikisi her VOTE'a anlamsız bir şey diyor: aday asla leader olmamalı
        for garbage in ("VOTE_OK", "VOTE_OK x", "OK 1", "PONG", "ERR UNKNOWN", ""):
            with self.subTest(cevap=garbage):
                now = [0.0]
                n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: garbage,
                             timeout_range=(0.1, 0.2), rng=random.Random(1), clock=lambda: now[0])
                for _ in range(300):
                    now[0] += STEP
                    n.tick()
                self.assertFalse(n.is_leader())

    def test_daha_buyuk_termli_ret_adayligi_bitirir(self):
        now = [0.0]
        n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: "VOTE_NO 9",
                     timeout_range=(0.1, 0.2), rng=random.Random(1), clock=lambda: now[0])
        while n.term() == 0:
            now[0] += STEP
            n.tick()
        self.assertEqual((n.term(), n.state()), (9, FOLLOWER))

    def test_eski_termli_onay_sayilmaz(self):
        # Gecikmiş bir cevap: önceki term'de verilmiş VOTE_OK. Bu term'in oyu değil, sayılmamalı.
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

    def test_oy_beklenirken_gelen_lead_kazanir(self):
        # Aday VOTE'larını gönderirken aynı term'in leader'ından LEAD gelir (başka aday kazanmış).
        # Oylar sonra gelse de bu sunucu leader OLMAMALI: aynı term'de iki leader olurdu.
        now = [0.0]
        holder = {}

        def send(peer, line):
            if line.startswith("VOTE"):
                term = int(line.split()[1])
                holder["n"].handle(parse_line(format_lead(term, 5002)))   # tam bu anda LEAD geldi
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

    def test_oy_verince_secim_suresi_yeniden_baslar(self):
        # Raft: oy veren follower, adaya leader olması için zaman tanır (kendi süresini sıfırlar).
        # Sıfırlamasaydı, oy verdiği aday LEAD gönderemeden kendisi de aday olup seçimi bozardı.
        now = [0.0]
        n = Election(5000, [(HOST, 5001), (HOST, 5002)], send=lambda peer, line: None,
                     timeout_range=(1.0, 1.0), clock=lambda: now[0])
        n.tick()                                           # süre 0'da başladı, 1,0'da dolacak
        now[0] = 0.9
        self.assertEqual(n.handle(parse_line(format_vote(1, 5001))), "VOTE_OK 1")
        now[0] = 1.5                                        # eski süre dolmuş, yenisi (1,9) dolmamış
        n.tick()
        self.assertEqual((n.state(), n.term()), (FOLLOWER, 1))
        now[0] = 2.0
        n.tick()
        self.assertEqual((n.state(), n.term()), (CANDIDATE, 2))

    def test_geri_cagirma_hatasi_secimi_durdurmaz(self):
        sim = Sim(seed=9)
        for node in sim.nodes.values():
            node._on_change = lambda port, term: 1 / 0
        with self.assertLogs("election", level="ERROR"):
            took = sim.run_until(lambda: sim.one_leader() is not None, 10)
        self.assertIsNotNone(took)


class TestParalelGonderim(unittest.TestCase):
    """Kapalı bir eş (Windows'ta bağlanma 0,3 sn'lik zaman aşımına kadar sürer) canlı eşe giden
    mesajı geciktirmemeli. Sırayla gönderilseydi, ölü eş listede önce geldiğinde canlı eşe giden
    VOTE 0,3 sn gecikir ve bu sürede diğer follower da aday olup oyları bölebilirdi (Windows, 06.12)."""

    DEAD, ALIVE = (HOST, 5001), (HOST, 5002)

    def make(self, answer_for_alive):
        arrivals = []
        start = [None]

        def send(peer, line):
            if peer == self.DEAD:
                time.sleep(0.3)                           # Windows: kapalı port zaman aşımını doldurur
                return None
            arrivals.append((line.split()[0], time.monotonic() - start[0]))
            return answer_for_alive(line)

        now = [0.0]
        node = Election(5000, [self.DEAD, self.ALIVE], send=send, timeout_range=(0.1, 0.2),
                        heartbeat=0.05, rng=random.Random(1), clock=lambda: now[0])
        return node, now, start, arrivals

    def test_vote_kapali_ese_takilmaz(self):
        node, now, start, arrivals = self.make(lambda line: f"VOTE_OK {line.split()[1]}"
                                               if line.startswith("VOTE") else f"OK {line.split()[1]}")
        node.tick()                                       # sayaç başlar
        now[0] = 1.0                                      # seçim süresi doldu
        start[0] = time.monotonic()
        node.tick()                                       # aday olur, VOTE gönderir, leader olur, LEAD gönderir
        votes = [t for kind, t in arrivals if kind == "VOTE"]
        self.assertEqual(len(votes), 1)
        self.assertLess(votes[0], 0.1)                    # ölü eşi beklemedi
        self.assertTrue(node.is_leader())                 # 2 oy (kendisi + canlı eş) = çoğunluk

    def test_lead_kapali_ese_takilmaz(self):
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
    """Ölçüm için çevrimdışı tahmin: leader düşünce yeni leader ne zaman? (bölüm 7'deki tablo)"""

    def test_yeni_leader_suresi_beklenen_aralikta(self):
        times = []
        for seed in range(30):
            sim = Sim(seed=100 + seed)
            sim.run_until(lambda: sim.one_leader() is not None, 10)
            sim.run(HB * 1.5)                                 # leader en az bir LEAD göndermiş olsun
            sim.down.add(sim.one_leader())
            times.append(sim.run_until(lambda: sim.one_leader() is not None, 10))
        self.assertNotIn(None, times)
        # Son LEAD ile düşme arasında en fazla HB var; sonra RANGE içinde seçim
        self.assertGreaterEqual(min(times), RANGE[0] - HB - STEP)
        self.assertLessEqual(max(times), RANGE[1] + STEP)


class TestTcp(unittest.TestCase):
    """Gerçek TCP ve gerçek saat: varsayılan taşıma (tcp_send) ve start()/stop() çalışıyor mu?"""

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
        """Küçük bir sunucu: her bağlantıda satırları okuyup election.handle'a verir."""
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

    def test_gercek_agda_secim_ve_yeniden_secim(self):
        leader = self.wait_one_leader(self.nodes)
        self.assertIsNotNone(leader)
        # Leader'ı durdur (thread'i dursun ve sunucusu cevap vermesin)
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
