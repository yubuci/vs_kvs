"""
Key-Value-Store client'ı.

Dört mod:
    Tek komut:  python -m client.client --port 5000 SET k1 merhaba dünya
                python -m client.client --port 5000 GET k1
    Shell:      python -m client.client --port 5000        (komut verilmezse)
    Küme (L2):  python -m client.client --servers servers.json SET k1 merhaba
    Shard (L3): python -m client.client --cluster servers_level3.json SET k1 merhaba
                python -m client.client --cluster servers_level3.json --placement modn GET k1
    Shard (L4): python -m client.client --cluster servers_level4.json SET k1 merhaba
                ("replicas": 2 dosyada: key'in iki kopyası var, sahibi kapalıysa yedeğe gidilir)
    Level 5:    python -m client.client --cluster servers_level5.json LEADER
                (her sunucuya "leader kim?" sorulur; özet + sunucu başına satır yazılır)

Client satırı olduğu gibi sunucuya gönderir; doğrulamada son söz sunucunundur.
Küme modunda yalnızca "komut SET mi?" sorusuna bakılır (yönlendirme için).
"""

import argparse
import socket
import sys

from common.config import VALID_PLACEMENTS, ConfigError, load_servers, load_shard_config, primary_of
from common.protocol import (
    CMD_GET, CMD_LEADER, CMD_SET, CMD_STATS, ENCODING, ERR_SYNCING, RESP_STATS, encode_line,
    format_leader, format_stats, parse_leader, parse_not_primary, parse_wrong_node, read_line,
)
from common.ring import DEFAULT_VNODES, make_owners, node_id

TIMEOUT = 3.0   # saniye; bağlanma ve cevap bekleme için (docs/protokol.md)


class KVError(Exception):
    """Sunucuya ulaşılamadı ya da bağlantı koptu."""


class KVTimeout(KVError):
    """Sunucu zamanında cevap vermedi (bağlantı açıktı ama cevap gelmedi).

    KVError'un alt sınıfı: `except KVError` yazan eski kodlar değişmeden çalışır.
    Ayrı bir sınıf olmasının nedeni send_command()'daki yeniden deneme kuralı (aşağıda).
    """


class KVClient:
    """Sunucuyla tek bir TCP bağlantısı üzerinden konuşur.

    Bağlantı ilk komutta açılır ve açık tutulur (shell modunda art arda komut).
    Yük testi ve Replicator bu sınıfı kullanır. Thread-safe DEĞİLDİR: aynı
    nesneyi birden fazla thread kullanacaksa kilit çağıranın işidir
    (Replicator bunu her backup için ayrı bir kilitle yapar).
    """

    def __init__(self, host, port, timeout=TIMEOUT):
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock = None
        self._reader = None

    def describe(self):
        """Kullanıcıya gösterilecek kısa ad: 'host:port'."""
        return f"{self.host}:{self.port}"

    def connect(self):
        try:
            self._sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        except OSError as e:
            self._sock = None
            raise KVError(f"Sunucuya ulaşılamıyor ({self.host}:{self.port}): {e}") from e
        # Sunucudaki ile aynı çerçeveleme: satırlar yalnızca \n'de bölünür
        self._reader = self._sock.makefile("r", encoding=ENCODING, newline="\n")

    def close(self):
        # The reader made by makefile() holds its OWN reference to the socket: socket.close()
        # alone only marks the socket closed, the file descriptor stays open until the reader is
        # closed too (or garbage collected, which raises a ResourceWarning). So close both.
        for resource in (self._reader, self._sock):
            if resource is not None:
                try:
                    resource.close()
                except OSError:
                    pass
        self._sock = None
        self._reader = None

    def send_command(self, line):
        """Bir komut satırı gönderir ve sunucunun cevap satırını döndürür.

        Açık bağlantı kopmuşsa (ör. sunucu yeniden başlatıldı) bir kez yeniden
        bağlanıp komutu tekrar gönderir. SET ve GET tekrarlanınca aynı sonucu
        verdiği için bu güvenlidir. Yine başarısız olursa KVError fırlatır.

        ZAMAN AŞIMINDA YENİDEN DENEME YOK (KVTimeout): sunucu "kopmuş" değil,
        "cevap vermiyor". Tekrar denemek bekleme süresini ikiye katlardı
        (Replicator'da 1 sn yerine 2 sn) ve takılı kalmış bir sunucuya ikinci
        kez aynı komutu yollardı. Hızlı başarısız olmak daha iyidir.
        """
        yeniden_dene = self._sock is not None   # yalnızca eski bir bağlantı kopmuşsa
        try:
            return self._send_once(line)
        except KVTimeout:
            raise                                # zaman aşımı: tekrar deneme
        except KVError:
            if not yeniden_dene:
                raise
        return self._send_once(line)

    def _send_once(self, line):
        if self._sock is None:
            self.connect()
        try:
            self._sock.sendall(encode_line(line))
            response = read_line(self._reader)
        except socket.timeout as e:
            self.close()
            raise KVTimeout(f"Sunucu {self.timeout:g} sn içinde cevap vermedi") from e
        except (OSError, ValueError) as e:
            self.close()
            raise KVError(f"Bağlantı koptu: {e}") from e

        if response is None:              # sunucu bağlantıyı kapattı
            self.close()
            raise KVError("Sunucu bağlantıyı kapattı")
        return response

    # with KVClient(...) as c:  kullanımı için
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class ClusterClient:
    """Level 2: servers.json'daki sunuculara komutları yönlendirir.

    Kurallar (Level 2 planı, bölüm 5):
      SET                       -> primary'ye
      GET, STATS (ve diğerleri) -> listedeki ilk ULAŞILABİLİR sunucuya
      ERR NOT_PRIMARY <port>    -> o porta (cevabı veren sunucuyla aynı host) bağlanıp
                                   komutu BİR KEZ tekrarlar
      bağlantı hatası (okuma)   -> listedeki sıradaki sunucu denenir
      hiçbiri ulaşılamıyor      -> KVError

    Yönlendirme kararı client'tadır (sunucular birbirini bilmeden de çalışır) ve
    yalnızca ilk kelimeye bakar: protokol kuralları (key/value doğrulaması) burada
    TEKRARLANMAZ, son söz yine sunucunundur.

    Primary'ye ulaşılamazsa SET başarısız olur: failover YOK, yeni primary seçilmez.
    Bu Level 2'nin bilinen sınırıdır (Level 5'in gerekçesi). GET ise backup'tan gelir.

    KVClient gibi thread-safe DEĞİLDİR.
    """

    def __init__(self, servers, timeout=TIMEOUT):
        # servers: load_servers() çıktısı. Sıra önemlidir (okuma bu sırayla denenir).
        self._addresses = [(s["host"], s["port"]) for s in servers]
        primary = primary_of(servers)                    # primary yoksa hemen ConfigError
        self._primary_addr = (primary["host"], primary["port"])
        self._timeout = timeout
        # Adres -> KVClient. Bağlantılar tembel açılır ve yeniden kullanılır.
        # Yönlendirme listede olmayan bir port gösterirse onun için de buraya eklenir.
        self._clients = {}

    def describe(self):
        """Kullanıcıya gösterilecek kısa ad: 'N sunucu (host:port, ...)'."""
        return f"{len(self._addresses)} sunucu ({self._format_addresses(self._addresses)})"

    def connect(self):
        """En az bir sunucuya bağlanılabildiğini doğrular (shell açılışındaki erken kontrol)."""
        for addr in self._addresses:
            try:
                self._client_for(addr).connect()
                return
            except KVError:
                continue
        raise KVError("Hiçbir sunucuya ulaşılamıyor: " + self._format_addresses(self._addresses))

    def send_command(self, line):
        """Komutu yönlendirir ve cevap satırını döndürür; ulaşılamazsa KVError fırlatır."""
        if self._is_write(line):
            response, answered_by = self._send_to_primary(line), self._primary_addr
        else:
            response, answered_by = self._send_to_first_reachable(line)

        # Cevap "ERR NOT_PRIMARY <port>" ise tam BİR kez o porta yönlendir.
        # Döngü yok: ikinci cevap yine NOT_PRIMARY ise olduğu gibi döndürülür. İki sunucu
        # birbirini gösterirse (yanlış yapılandırma) sonsuz gidip gelme olmaz.
        port = parse_not_primary(response)
        if port is not None:
            redirect_addr = (answered_by[0], port)
            response = self._ask(redirect_addr, line)
        return response

    def close(self):
        for client in self._clients.values():
            client.close()
        self._clients.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # --- iç yardımcılar --------------------------------------------------------

    @staticmethod
    def _is_write(line):
        """Satır bir SET mi? Yalnızca ilk kelimeye bakar; sunucudaki ayrıştırmayla aynı kural
        (boşlukta böl, büyük/küçük harf fark etmez), ama key/value doğrulaması yapılmaz."""
        return line.split(" ", 1)[0].upper() == CMD_SET

    @staticmethod
    def _format_addresses(addresses):
        return ", ".join(f"{host}:{port}" for host, port in addresses)

    def _client_for(self, addr):
        if addr not in self._clients:
            self._clients[addr] = KVClient(addr[0], addr[1], timeout=self._timeout)
        return self._clients[addr]

    def _ask(self, addr, line):
        return self._client_for(addr).send_command(line)

    def _send_to_primary(self, line):
        try:
            return self._ask(self._primary_addr, line)
        except KVError as e:
            host, port = self._primary_addr
            raise KVError(f"Primary'ye ulaşılamıyor ({host}:{port}); yazma yapılamıyor: {e}") from e

    def _send_to_first_reachable(self, line):
        """Sırayla dener; ilk cevap veren sunucunun (cevap, adres) çiftini döndürür."""
        for addr in self._addresses:
            try:
                return self._ask(addr, line), addr
            except KVError:
                continue                  # bu sunucu cevap vermedi: sıradakine geç
        raise KVError("Hiçbir sunucuya ulaşılamıyor: " + self._format_addresses(self._addresses))


class KVRoutingError(KVError):
    """The servers disagree about who holds a key (two ERR WRONG_NODE in a row).

    This is a CONFIGURATION bug (servers and client use different files, i.e. different rings),
    not a dead server. Failover must NOT hide it: trying the next copy would only make the
    wrong config harder to notice. So ShardedClient raises this at once, even with replicas >= 2.
    A subclass of KVError: `except KVError` code (run_once, the shell) keeps working.
    """


class ShardedClient:
    """Level 3/4: sends every command to a server that HOLDS the key.

    Rules:
      SET / GET <key>      -> the key's copy holders, from make_owners(...)(key) = [owner, backup, ...]
                              replicas = 1 (Level 3): only the owner; if it is down -> KVError (no failover)
                              replicas >= 2 (Level 4): tried IN ORDER; the next one is tried when a holder
                                is unreachable, times out or answers ERR SYNCING (it is still recovering)
      ERR WRONG_NODE <port>-> the same host, that port; the command is repeated ONCE (Level 3 rule)
      STATS                -> asked from EVERY server; the answer is "STATS <total>" (copies included,
                              so with replicas = 2 the number of different keys is about total / 2)
      LEADER               -> Level 5: asked from EVERY server; the answer is the view of the server
                              with the HIGHEST term (see _agreed_leader); leaders() gives every answer
      anything else        -> the FIRST server in the list (no key, nothing to route by:
                              the server's own validation gives the ERR answer)

    Placement and failover are decided here, in the client (like Level 2's routing). The servers
    never forward requests to each other; that keeps them simple (plan 3.1).

    What does NOT cause failover: any normal answer, including ERR FULL, ERR KEY or NOT_FOUND.
    Those are the server's real answer for that key; asking the other copy would hide it.

    Known limit (plan 11): if the owner applied a SET but its answer timed out, the SET is sent to
    the backup again. The value is the same, only the seq advances twice: harmless.

    The routing code never validates keys or values: the last word belongs to the server.
    Like KVClient, this class is NOT thread-safe.
    """

    def __init__(self, servers, placement="ring", vnodes=DEFAULT_VNODES, replicas=1, timeout=TIMEOUT):
        # servers: the "servers" list of load_shard_config(); the ORDER is kept.
        # node_id() is the only place that spells a node ("127.0.0.1:5000"): ring and client agree.
        self._addresses = {}                              # node id -> (host, port), in config order
        for server in servers:
            self._addresses[node_id(server["host"], server["port"])] = (server["host"], server["port"])
        if len(self._addresses) != len(servers):
            raise ValueError("the same server is listed twice")
        # make_owners raises ValueError for: no servers, an unknown mode, bad vnodes,
        # replicas < 1 or replicas > number of servers. With replicas = 1 its first element is
        # exactly make_placement(...)(key), so Level 3 routing is unchanged (ring.py contract).
        self._owners = make_owners(placement, list(self._addresses), replicas, vnodes)
        self._placement = placement
        self._replicas = replicas
        self._timeout = timeout
        self._clients = {}                                # (host, port) -> KVClient, opened lazily
        self._last_server = None                          # node id that gave the last answer

    def describe(self):
        """Short name for the user: 'N sunucu, ring, 2 kopya (host:port, ...)'."""
        copies = f", {self._replicas} kopya" if self._replicas > 1 else ""
        return f"{len(self._addresses)} sunucu, {self._placement}{copies} ({', '.join(self._addresses)})"

    def connect(self):
        """Check that at least one server is reachable (the early check when the shell opens)."""
        for addr in self._addresses.values():
            try:
                self._client_for(addr).connect()
                return
            except KVError:
                continue
        raise KVError("Hiçbir sunucuya ulaşılamıyor: " + ", ".join(self._addresses))

    def send_command(self, line):
        """Route the command and return the answer line; raise KVError if it cannot be done."""
        self._last_server = None          # reset first: after a failed command there is no "last server"
        parts = line.split(" ", 2)                        # same split as common.protocol.parse_line
        cmd = parts[0].upper()

        if cmd == CMD_STATS and len(parts) == 1:
            return self._total_stats()                    # every server answered: no single last_server

        if cmd == CMD_LEADER and len(parts) == 1:
            return self._agreed_leader()                  # Level 5: every server is asked

        if cmd in (CMD_SET, CMD_GET) and len(parts) >= 2 and parts[1]:
            holders = [self._addresses[nid] for nid in self._owners(parts[1])]
            if len(holders) == 1:
                response, answered_by = self._send_to_owner(holders[0], line)    # Level 3: no failover
            else:
                response, answered_by = self._send_with_failover(holders, line)  # Level 4
            self._last_server = node_id(*answered_by)
            return response

        # No key to route by (or a command that is not routed): any server gives the right ERR
        first = next(iter(self._addresses.values()))
        response = self._ask(first, line)
        self._last_server = node_id(*first)
        return response

    def last_server(self):
        """Node id ("127.0.0.1:5001") of the server that answered the last command, or None.

        None before the first command, after STATS (all servers answered) and after a command
        that failed. The Level 4 demo and the latency measurement use this to show WHO answered:
        the owner normally, the backup when the owner is down.
        """
        return self._last_server

    def leaders(self):
        """Level 5: {"127.0.0.1:5000": (term, leader_port | None) | None, ...} in config order.

        Her sunucuya LEADER sorulur. Değer:
          (term, port)   bu sunucuya göre term'in leader'ı port
          (term, None)   bu sunucu leader bilmiyor (seçim sürüyor ya da henüz hiç olmadı: "LEADER NONE")
          None           sunucuya ulaşılamadı ya da cevap LEADER biçiminde değil (ör. Level 4
                         sunucusunun "ERR UNKNOWN"u)
        """
        result = {}
        for nid, addr in self._addresses.items():
            try:
                result[nid] = parse_leader(self._ask(addr, CMD_LEADER))
            except KVError:
                result[nid] = None
        return result

    def stats_per_server(self):
        """{"127.0.0.1:5000": 87, ...} in config order; None for a server with no usable answer."""
        counts = {}
        for nid, addr in self._addresses.items():
            try:
                counts[nid] = self._parse_stats(self._ask(addr, CMD_STATS))
            except KVError:
                counts[nid] = None
        return counts

    def close(self):
        for client in self._clients.values():
            client.close()
        self._clients.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # --- internal helpers ----------------------------------------------------------

    def _client_for(self, addr):
        if addr not in self._clients:
            self._clients[addr] = KVClient(addr[0], addr[1], timeout=self._timeout)
        return self._clients[addr]

    def _ask(self, addr, line):
        return self._client_for(addr).send_command(line)

    def _send_to_owner(self, owner, line, unreachable_note=" (failover yok)"):
        """Ask ONE copy holder, following ERR WRONG_NODE once. Returns (answer, address that answered).

        Raises KVError if the holder (or the redirect target) cannot be reached, and KVRoutingError
        if the redirect target ALSO answers WRONG_NODE (no loop: two servers that point at each
        other would bounce the command forever).
        unreachable_note ends the "cannot reach" message: Level 3 says there is no failover;
        the failover path passes "" because it will try the next copy anyway.
        """
        try:
            response = self._ask(owner, line)
        except KVError as e:
            raise KVError(f"Key'in sahibi {node_id(*owner)} sunucusuna ulaşılamıyor"
                          f"{unreachable_note}: {e}") from e

        port = parse_wrong_node(response)
        if port is None:
            return response, owner                        # the normal case: no redirect

        # The server says another port holds the key: ask THAT one, exactly once.
        redirect = (owner[0], port)
        try:
            response = self._ask(redirect, line)
        except KVError as e:
            raise KVError(f"{node_id(*owner)} key'in {node_id(*redirect)} sunucusunda "
                          f"olduğunu söyledi ama oraya ulaşılamıyor: {e}") from e
        if parse_wrong_node(response) is not None:
            # It also means the servers and this client use DIFFERENT configs (a different ring).
            raise KVRoutingError(f"Sunucular key'in sahibi konusunda anlaşamıyor ({node_id(*owner)} ve "
                                 f"{node_id(*redirect)} birbirini gösteriyor): yapılandırma dosyaları "
                                 f"farklı olabilir")
        return response, redirect

    def _send_with_failover(self, holders, line):
        """Level 4: try the copy holders in order (owner first); return the first real answer.

        Reasons to move on to the next holder:
          - KVError (connection refused, connection dropped, timeout): the server is down or hung
          - ERR SYNCING: the server restarted and is still pulling its data; its answer would be
            wrong (an empty store says NOT_FOUND), so the other copy must answer
        Every other answer is returned as it is. KVRoutingError is NOT a reason to move on
        (see KVRoutingError). If no holder answers, KVError names every address that was tried.
        """
        failures = []
        for addr in holders:
            try:
                response, answered_by = self._send_to_owner(addr, line, unreachable_note="")
            except KVRoutingError:
                raise                                     # a config bug, not a dead server
            except KVError as e:
                failures.append(str(e))
                continue
            if response == ERR_SYNCING:
                failures.append(f"{node_id(*answered_by)} toparlanıyor ({ERR_SYNCING})")
                continue
            return response, answered_by
        raise KVError(f"Key'in hiçbir kopyası cevap vermedi ({len(holders)} kopya denendi): "
                      + " | ".join(failures))

    @staticmethod
    def _parse_stats(response):
        """'STATS <n>' -> n (0 is valid!); anything else -> None."""
        word, _, number = response.partition(" ")
        if word == RESP_STATS and number.isascii() and number.isdigit():
            return int(number)
        return None

    def _agreed_leader(self):
        """Tek satırlık LEADER cevabı: en BÜYÜK term'i bildiren sunucunun gördüğü (summarize_leaders).
        Hiçbir sunucudan LEADER cevabı gelmezse KVError (STATS'taki gibi: tahmin etmek yerine hata)."""
        summary = summarize_leaders(self.leaders())
        if summary is None:
            raise KVError("LEADER: hiçbir sunucudan cevap alınamadı (sunucular kapalı ya da self_healing kapalı)")
        return format_leader(*summary)

    def _total_stats(self):
        counts = self.stats_per_server()
        missing = [nid for nid, count in counts.items() if count is None]
        if missing:
            # A total that silently skips a server would look like data was lost.
            raise KVError("STATS eksik, şu sunuculardan sayı alınamadı: " + ", ".join(missing))
        return format_stats(sum(counts.values()))


def format_stats_report(counts):
    """Text for the shell's STATS: the total, then one line per server (a dict from stats_per_server)."""
    known = [count for count in counts.values() if count is not None]
    missing = len(counts) - len(known)
    total = f"STATS {sum(known)}"
    if missing:
        total += f" (EKSİK: {missing} sunucuya ulaşılamadı)"
    lines = [total]
    for nid, count in counts.items():
        lines.append(f"  {nid}: {'ulaşılamıyor' if count is None else count}")
    return "\n".join(lines)


def summarize_leaders(leaders):
    """leaders(): sözlüğünden tek bir (term, leader_port | None); hiç cevap yoksa None.

    Kural: en BÜYÜK term'i bildiren sunucuların gördüğü. Neden: bir leader düştükten hemen sonra
    bazı sunucular birkaç yüz ms boyunca eski leader'ı (eski term'le) söylemeye devam eder. Raft'ta
    daha büyük term her zaman daha yeni bilgidir; aynı term'de iki farklı leader olamaz (seçim
    güvenliği), bu yüzden o term'in leader'ı tektir. O term'i bilenlerden biri leader söylüyorsa o,
    hiçbiri söylemiyorsa None (seçim sürüyor).
    """
    answers = [a for a in leaders.values() if a is not None]
    if not answers:
        return None
    top = max(term for term, _port in answers)
    named = [port for term, port in answers if term == top and port is not None]
    return top, (named[0] if named else None)


def format_leader_report(leaders):
    """LEADER için kabuk metni: önce özet satırı (summarize_leaders), sonra sunucu başına bir satır."""
    summary = summarize_leaders(leaders)
    lines = [format_leader(*summary) if summary else "LEADER ? (hiçbir sunucudan cevap yok)"]
    for nid, answer in leaders.items():
        if answer is None:
            text = "ulaşılamıyor / LEADER bilmiyor"
        elif answer[1] is None:
            text = f"term {answer[0]}, leader yok (seçim sürüyor)"
        else:
            text = f"term {answer[0]}, leader {answer[1]}"
        lines.append(f"  {nid}: {text}")
    return "\n".join(lines)


def _is_leader_command(client, line):
    """LEADER, sharding client'ında sunucu başına raporla gösterilir (tek komut ve kabuk)."""
    return line.strip().upper() == CMD_LEADER and hasattr(client, "leaders")


def run_once(client, line):
    """Tek komut modu. Çıkış kodu: 0 başarılı, 1 sunucu ERR döndü, 2 bağlantı hatası."""
    if _is_leader_command(client, line):
        # Level 5: tek satır yerine sunucu başına rapor (demo ve hata ayıklama için daha faydalı)
        leaders = client.leaders()
        print(format_leader_report(leaders))
        return 0 if summarize_leaders(leaders) else 2
    try:
        response = client.send_command(line)
    except KVError as e:
        print(f"Hata: {e}", file=sys.stderr)
        return 2
    print(response)
    return 1 if response.startswith("ERR") else 0


def run_shell(client):
    """Etkileşimli mod: 'exit' ya da 'quit' ile çıkılır."""
    print(f"{client.describe()} sunucusuna bağlanılıyor. Komutlar: SET <key> <value>, GET <key>, STATS, "
          f"LEADER (Level 5), exit")
    try:
        client.connect()
    except KVError as e:
        print(f"Hata: {e}", file=sys.stderr)
        return 2

    while True:
        try:
            line = input("kvs> ")
        except (EOFError, KeyboardInterrupt):   # Ctrl+Z / Ctrl+D / Ctrl+C
            print()
            break

        if line.strip().lower() in ("exit", "quit"):
            break
        if not line.strip():                    # boş satırı göndermeye gerek yok
            continue

        try:
            if line.strip().upper() == CMD_STATS and hasattr(client, "stats_per_server"):
                print(format_stats_report(client.stats_per_server()))   # sharded: total + per server
            elif _is_leader_command(client, line):
                print(format_leader_report(client.leaders()))           # Level 5: özet + sunucu başına
            else:
                print(client.send_command(line))
        except KVError as e:
            # Bağlantı kapandı; bir sonraki komutta yeniden bağlanmayı deneyecek
            print(f"Hata: {e}", file=sys.stderr)
    return 0


def build_client(args):
    """Create the client the command line asks for. Raises ConfigError for a bad config file."""
    if args.cluster:
        config = load_shard_config(args.cluster)
        # --placement overrides the file (the measurement scripts compare both modes).
        # replicas comes ONLY from the file (plan 3.7): client and servers must agree on it, and
        # the file is the one thing they share. A client-side --replicas could only disagree.
        return ShardedClient(config["servers"], placement=args.placement or config["placement"],
                             vnodes=config["vnodes"], replicas=config["replicas"])
    if args.servers:
        return ClusterClient(load_servers(args.servers))
    return KVClient(args.host, args.port)


def main():
    parser = argparse.ArgumentParser(description="Key-Value-Store client'ı")
    parser.add_argument("--host", default="127.0.0.1", help="sunucu adresi (varsayılan: 127.0.0.1)")
    parser.add_argument("--port", type=int, help="sunucu portu (tek sunucu modu)")
    parser.add_argument("--servers", help="servers.json yolu (Level 2 küme modu; --port ile birlikte kullanılmaz)")
    parser.add_argument("--cluster", help="servers_level3/4/5.json yolu (sharding; kopya sayısı "
                                          "dosyadaki \"replicas\"; --port ve --servers ile birlikte kullanılmaz)")
    parser.add_argument("--placement", choices=VALID_PLACEMENTS,
                        help="dosyadaki yerleştirmeyi geçersiz kıl (yalnızca --cluster ile)")
    parser.add_argument("command", nargs=argparse.REMAINDER,
                        help="tek komut, ör. SET k1 merhaba; verilmezse shell açılır")
    args = parser.parse_args()

    # Tam olarak biri gerekli: --port (Level 1), --servers (Level 2) ya da --cluster (Level 3)
    chosen = [name for name, given in (("--port", args.port is not None),
                                       ("--servers", bool(args.servers)),
                                       ("--cluster", bool(args.cluster))) if given]
    if len(chosen) > 1:
        parser.error(" ve ".join(chosen) + " birlikte kullanılamaz")
    if not chosen:
        parser.error("--port, --servers ya da --cluster gerekli")
    if args.placement and not args.cluster:
        parser.error("--placement yalnızca --cluster ile kullanılabilir")

    try:
        client = build_client(args)
    except ConfigError as e:
        print(f"Hata: {e}", file=sys.stderr)           # traceback değil, anlaşılır mesaj
        raise SystemExit(2)

    with client:
        if args.command:
            # Value birden fazla argüman olarak gelir; tek boşlukla birleştirilir
            code = run_once(client, " ".join(args.command))
        else:
            code = run_shell(client)
    raise SystemExit(code)


if __name__ == "__main__":
    main()