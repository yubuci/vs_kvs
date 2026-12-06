"""
Level 5: leader seçimi (Raft-lite). Bkz. docs/level5_gorevler.md 3.1 ve 3.5, docs/protokol.md 1.4.

Raft'ın (Ongaro & Ousterhout 2014) yalnızca SEÇİM kısmı:
  - Her sunucu follower, candidate ya da leader'dır ve bir "term" sayacı tutar.
  - Follower, belirli bir süre (rastgele 1,5–3 sn) leader'dan haber almazsa aday olur:
    term'i bir artırır, kendine oy verir ve diğerlerinden VOTE ister.
  - Çoğunluğun (3 sunucuda 2) oyunu alan leader olur ve 500 ms'de bir LEAD gönderir.
  - Her sunucu bir term'de EN FAZLA BİR oy verir. Bu yüzden aynı term'de iki leader olamaz:
    ikisi de çoğunluk istiyor, iki çoğunluk en az bir ortak sunucuda kesişir.
  - Daha büyük bir term gören herkes (leader dahil) o term'e geçer ve follower olur.
Raft'tan küçük bir ek ("check quorum"): leader, en uzun seçim süresi boyunca çoğunluktan LEAD
onayı alamazsa kendiliğinden follower olur. Böylece azınlıkta kalmış (ağdan kopmuş) eski bir leader
sonsuza kadar "leader'ım" demez; çoğunluk tarafı o sırada zaten yeni bir leader seçmiş olur.
Bilerek ALINMAYAN kısım: log replikasyonu (veriyi Level 4 replikasyonu taşıyor), oy verirken
log karşılaştırması ve term/oyun diske yazılması (yeniden başlayan sunucu term 0'dan başlar).

Tasarım: zaman ve ağ dışarıdan verilir, böylece sınıf ağsız ve beklemesiz test edilebilir.
  - tick(now): "şu an saat now" der; süre dolduysa seçim başlatır ya da LEAD gönderir.
    start() bunu bir thread'de gerçek saatle çağırır; testler sahte saatle kendileri çağırır.
  - send(peer, line) -> cevap satırı ya da None: varsayılanı KVClient ile TCP; testlerde
    diğer Election nesnesinin handle()'ını doğrudan çağıran bir fonksiyon.
  - rng: rastgele seçim süreleri için (testlerde tohumlu random.Random).
Mesajlar eşlere PARALEL gönderilir (_broadcast): Windows kapalı bir porta bağlanmayı hemen
reddetmiyor, 0,3 sn'lik zaman aşımını dolduruyor. Sırayla gönderilseydi, ölü leader listede önce
geldiğinde canlı eşe giden VOTE 0,3 sn gecikirdi; bu sürede diğer follower da aday olup oyları
bölebiliyordu (Windows ölçümünde görüldü: bir tekrarda iki tur split vote, 6,5 sn).
Kilit, ağ beklenirken TUTULMAZ: iki aday aynı anda birbirine VOTE gönderirse, ikisi de karşı
tarafın isteğini cevaplayabilmeli (kilit tutulsaydı ikisi de karşı tarafın zaman aşımını beklerdi).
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

TIMEOUT_RANGE = (1.5, 3.0)   # sn; seçim süresi bu aralıktan rastgele (plan 3.1)
HEARTBEAT = 0.5              # sn; leader bu aralıkla LEAD gönderir
SEND_TIMEOUT = 0.3           # sn; tek bir VOTE/LEAD'in cevabını en fazla bu kadar bekle
TICK = 0.02                  # sn; start()'taki thread'in uyanma aralığı


def tcp_send(peer, line, timeout=SEND_TIMEOUT):
    """Varsayılan taşıma: tek satır gönder, cevabı döndür; ulaşılamazsa None. İstisna fırlatmaz.

    Her mesajda yeni bağlantı: seçim mesajları seyrek (saniyede birkaç), bağlantı tutmanın
    getirisi yok, ama kopmuş bir bağlantıyı yönetmenin karmaşıklığı var.
    """
    host, port = peer
    try:
        with KVClient(host, port, timeout=timeout) as client:
            return client.send_command(line)
    except KVError:
        return None


class Election:
    """Bir sunucunun seçim durumu. Thread-safe: handle() sunucu thread'lerinden, tick() kendi thread'inden."""

    def __init__(self, my_port, peers, on_leader_change=None, timeout_range=TIMEOUT_RANGE,
                 heartbeat=HEARTBEAT, send=None, rng=None, clock=time.monotonic):
        """
        my_port           bu sunucunun dinlediği port (VOTE ve LEAD'de gönderilir)
        peers             (host, port) listesi: kendisi HARİÇ kümedeki bütün sunucular
        on_leader_change  fonksiyon(leader_port | None, term); bilinen leader değişince çağrılır
                          (kilit dışında; içinden handle()/is_leader() çağrılabilir)
        send              fonksiyon(peer, line) -> cevap | None; varsayılan tcp_send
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
        self._voted_for = None           # bu term'de oy verilen port (None: henüz vermedi)
        self._leader = None              # bilinen leader'ın portu (None: bilinmiyor)
        self._deadline = None            # bu saatte leader'dan haber yoksa aday ol (ilk tick'te kurulur)
        self._next_heartbeat = 0.0       # leader iken bir sonraki LEAD zamanı
        self._last_quorum = 0.0          # leader iken çoğunluğun LEAD'i en son onayladığı an
        self._majority = (len(self._peers) + 1) // 2 + 1   # 3 sunucu -> 2, 5 -> 3, 1 -> 1

        self._thread = None
        self._stop = threading.Event()

    # --- dışarıdan okunan durum ---------------------------------------------------

    def is_leader(self):
        with self._lock:
            return self._state == LEADER

    def leader(self):
        """Bilinen leader'ın portu; leader biz isek kendi portumuz; bilinmiyorsa None."""
        with self._lock:
            return self._leader

    def term(self):
        with self._lock:
            return self._term

    def state(self):
        with self._lock:
            return self._state

    # --- gelen istekler (server.py çağırır) -----------------------------------------

    def handle(self, req):
        """VOTE, LEAD ve LEADER isteklerinin cevabı. req: protocol.parse_line'ın döndürdüğü Request."""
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
                return format_vote_reply(False, self._term)      # eski bir seçim: oy yok
            if term > self._term:
                changed = self._step_down(term)                  # yeni term: oyumuz yeniden serbest
            if self._voted_for in (None, candidate):             # term başına en fazla bir oy
                self._voted_for = candidate
                self._reset_deadline()        # oy verdik: bu aday leader olacak, ona zaman tanı (Raft)
                reply = format_vote_reply(True, self._term)
            else:
                reply = format_vote_reply(False, self._term)
        self._notify(changed)
        return reply

    def _handle_lead(self, term, leader):
        changed = None
        with self._lock:
            if term < self._term:
                return format_lead_reply(False, self._term)      # eski leader: ERR STALE <güncel term>
            if term > self._term:
                changed = self._step_down(term)
            elif self._state == LEADER and leader != self._me:
                # Aynı term'de ikinci bir leader: çoğunluk kuralıyla imkânsız olmalı. Olursa
                # güvenli taraf geri çekilmek; log'a yazılır ki test ve ölçüm bunu görsün.
                log.error("term %s: ikinci leader %s görüldü (ben de leader'ım)", term, leader)
                changed = self._step_down(term)
            self._state = FOLLOWER                               # aday da olsak LEAD'i kabul ederiz
            if self._leader != leader:
                self._leader = leader
                changed = (leader, self._term)
            self._reset_deadline()
            reply = format_lead_reply(True, self._term)
        self._notify(changed)
        return reply

    # --- zamanla ilerleyen kısım ----------------------------------------------------

    def tick(self, now=None):
        """Saat now iken yapılması gerekeni yap: süre dolduysa seçim başlat ya da LEAD gönder."""
        now = self._clock() if now is None else now
        with self._lock:
            if self._deadline is None:
                self._reset_deadline(now)                         # ilk tick: sayaç şimdi başlar
                return
            if self._state == LEADER:
                if now - self._last_quorum > self._range[1]:
                    # check quorum: en uzun seçim süresi boyunca çoğunluk onayı yok -> geri çekil
                    log.warning("term %s: çoğunluğa ulaşılamıyor, leader'lıktan çekiliyorum", self._term)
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
        # Kilit bırakıldı: ağ burada beklenir
        if action is None:
            self._notify(changed)
        elif action == "lead":
            self._send_heartbeats(term)
        else:
            self._run_election(term)

    def _start_election(self, now):
        """(kilit tutuluyor) aday ol: term + 1, kendine oy, yeni seçim süresi."""
        self._term += 1
        self._state = CANDIDATE
        self._voted_for = self._me
        self._leader = None
        self._reset_deadline(now)    # bu seçim sonuçsuz kalırsa (split vote) yeni süre dolunca tekrar
        log.info("term %s: aday oldum", self._term)
        return self._term

    def _broadcast(self, line):
        """line'ı bütün eşlere AYNI ANDA gönder; cevapları eş sırasıyla döndür (None: cevap yok).

        Her eş için bir thread: yavaş ya da kapalı bir eş diğerlerine giden mesajı geciktirmez.
        Toplam süre en yavaş eşinki kadar (send'in kendi zaman aşımı), toplamı değil.
        """
        replies = [None] * len(self._peers)

        def ask(i, peer):
            try:
                replies[i] = self._send(peer, line)
            except Exception:                                     # taşıma hata fırlatmamalı; yine de "cevap yok"
                log.exception("%s'e gönderilemedi", peer)

        threads = [threading.Thread(target=ask, args=(i, peer), daemon=True)
                   for i, peer in enumerate(self._peers)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        return replies

    def _run_election(self, term):
        """VOTE'ları gönder, oyları say, çoğunluk varsa leader ol."""
        votes = 1                                                 # kendi oyumuz
        line = format_vote(term, self._me)
        for raw in self._broadcast(line):
            reply = parse_vote_reply(raw or "")
            if reply is None:
                continue                                          # ulaşılamadı ya da bozuk: oy yok
            granted, their_term = reply
            if their_term > term:
                self._observe_term(their_term)                    # biz geride kalmışız
                return
            if granted and their_term == term:
                votes += 1
        changed = None
        with self._lock:
            # Ağ beklenirken durum değişmiş olabilir (başka bir LEAD/VOTE geldi): yalnızca hâlâ
            # aynı term'in adayıysak leader oluruz
            if self._state == CANDIDATE and self._term == term and votes >= self._majority:
                self._state = LEADER
                self._leader = self._me
                now = self._clock()
                self._next_heartbeat = now + self._heartbeat      # ilk LEAD aşağıda hemen gidiyor
                self._last_quorum = now                           # oyu veren çoğunluk = ilk onay
                changed = (self._me, term)
                log.info("term %s: leader oldum (%s oy)", term, votes)
        self._notify(changed)
        if changed:
            self._send_heartbeats(term)

    def _send_heartbeats(self, term):
        line = format_lead(term, self._me)
        acks = 1                                                  # kendimiz
        for raw in self._broadcast(line):
            reply = parse_lead_reply(raw or "")
            if reply is None:
                continue                                          # ulaşılamadı: onay yok
            accepted, their_term = reply
            if not accepted and their_term > term:
                self._observe_term(their_term)                    # ERR STALE: daha yeni bir term var
                return
            if accepted and their_term == term:
                acks += 1
        if acks >= self._majority:
            with self._lock:
                if self._state == LEADER and self._term == term:
                    self._last_quorum = self._clock()

    def _observe_term(self, term):
        """Bir cevapta daha büyük bir term gördük: o term'e geç ve follower ol."""
        changed = None
        with self._lock:
            if term > self._term:
                changed = self._step_down(term)
                self._reset_deadline()
        self._notify(changed)

    def _step_down(self, term):
        """(kilit tutuluyor) yeni term'e geç, follower ol. Leader bilgisi değiştiyse (port, term) döner."""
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
            except Exception:                                     # bir geri çağırma hatası seçimi durdurmasın
                log.exception("on_leader_change hatası")

    # --- thread ---------------------------------------------------------------------

    def start(self):
        """tick()'i gerçek saatle arka planda çağıran thread'i başlatır."""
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
            except Exception:                                     # thread ölürse seçim sessizce durur
                log.exception("tick hatası")
