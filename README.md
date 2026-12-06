# Verteilter Key-Value-Store

Projekt für *Verteilte Systeme* (INF511), WS 2026, Türkisch-Deutsche Universität.
Aufgabe: DTS-WS26-P01.

**Aktueller Stand:** Level 1 fertig (ein Server, mehrere gleichzeitige Clients); Level 2 (Primary-Backup-Replikation) in Arbeit.

## Voraussetzungen

- Python 3.11 oder neuer
- keine externen Bibliotheken

Alle Befehle werden im Wurzelverzeichnis des Projekts ausgeführt.

## Server starten

```
python -m server.server --port 5000
```

Beenden mit `Strg+C`. Mehrere Server können auf verschiedenen Ports gleichzeitig laufen:

```
python -m server.server --port 5001
```

## Client

Einzelner Befehl:

```
python -m client.client --port 5000 SET stadt1 Istanbul
python -m client.client --port 5000 GET stadt1
```

Interaktive Shell (ohne Befehl starten, beenden mit `exit`):

```
python -m client.client --port 5000
kvs> SET stadt2 Bursa und Umgebung
OK
kvs> GET stadt2
VALUE Bursa und Umgebung
kvs> STATS
STATS 2
```

| Befehl | Antwort |
|---|---|
| `SET <key> <value>` | `OK` oder `ERR KEY` / `ERR VALUE` / `ERR FULL` |
| `GET <key>` | `VALUE <value>` oder `NOT_FOUND` |
| `STATS` | `STATS <Anzahl der Einträge>` |

Grenzen: Key 1–16 Zeichen ohne Leerzeichen, Value 1–4080 Zeichen, höchstens 256 Einträge pro Server.
Das vollständige Protokoll steht in [docs/protokol.md](docs/protokol.md).

## Level 2: Primary-Backup-Cluster

Drei Server: ein Primary und zwei Backups. Die Adressen stehen in `servers.json` (Wurzelverzeichnis).

Cluster starten (drei Terminals, zuerst der Primary):

```
python -m server.server --port 5000 --role primary --peers 127.0.0.1:5001,127.0.0.1:5002
python -m server.server --port 5001 --role backup --primary 127.0.0.1:5000
python -m server.server --port 5002 --role backup --primary 127.0.0.1:5000
```

Client im Cluster-Modus (`--servers` statt `--port`; beides zusammen ist nicht erlaubt):

```
python -m client.client --servers servers.json SET stadt1 Istanbul
python -m client.client --servers servers.json GET stadt1
python -m client.client --servers servers.json
```

Regeln des Clients:

- `SET` geht an den Primary; `GET` und `STATS` gehen an den ersten erreichbaren Server der Liste.
- Antwortet ein Server mit `ERR NOT_PRIMARY <port>`, wiederholt der Client den Befehl einmal beim genannten Port.
- Ist der Primary nicht erreichbar, schlägt `SET` mit einer Fehlermeldung fehl (Exit-Code 2); `GET` wird weiter von einem Backup beantwortet. Einen automatischen Primary-Wechsel gibt es in Level 2 nicht; die automatische Fehlerbehandlung (Leaderwahl, Reparatur) kommt in Level 5 für den partitionierten Cluster.
- Eine fehlerhafte `servers.json` ergibt eine verständliche Fehlermeldung statt eines Tracebacks.

## Tests

Unit-Tests (Protokoll und Store):

```
python -m unittest discover -s tests -t . -v
```

Lasttest über das Netzwerk (startet seine eigenen Server auf den Ports ab 5100):

```
python -m tests.load_test
```

- Test A: 300 Clients fügen gleichzeitig neue Keys ein → genau 256 `OK`, 44 `ERR FULL`
- Test B: 50 Clients schreiben gleichzeitig denselben Key → ein konsistenter Eintrag

## Projektstruktur

```
common/protocol.py    Konstanten, Validierung, Parsen, Framing (inkl. REPL/SYNC/ENTRY)
common/config.py      servers.json lesen und prüfen (Level 2)
servers.json          Adressen und Rollen der Cluster-Server (Level 2)
server/store.py       Speicher im RAM mit Lock (max. 256 Einträge)
server/server.py      TCP-Server, ein Thread pro Verbindung
client/client.py      Client (Einzelbefehl, Shell, Cluster-Modus mit Routing)
tests/                Unit-Tests und Lasttest
docs/protokol.md      Protokollbeschreibung
docs/notlar.md        Entscheidungen und Probleme (Projekttagebuch)
```

## Bekannte Einschränkungen (Level 1)

- Die Daten liegen nur im RAM: Beim Beenden des Servers gehen sie verloren.
- Replikation nur vom Primary zu den Backups (Level 2); kein automatischer Primary-Wechsel und keine Partitionierung (Level 3). Fehlererkennung und Selbstheilung gibt es ab Level 5, und zwar für den partitionierten Cluster (`servers_level5.json`).
- Keine Authentifizierung und keine Verschlüsselung (laut Aufgabenstellung nicht verlangt).

<!-- README.md dosyasına eklenecek "Level 3" bölümü -->

## Level 3: sharding + consistent hashing

Level 2'de üç sunucu aynı veriyi tutuyordu (kapasite 256). Level 3'te key'ler sunuculara bölünür:
her key yalnızca sahibinde durur, üç sunucu birlikte 256'dan fazla kayıt saklar. Sahibi
consistent hashing (sanal düğümlü hash ring) belirler. Replikasyon bu level'da kapalıdır.

### Çalıştırma

```bash
# 1. Kümeyi başlat (servers_level3.json: 5000, 5001, 5002)
python -m scripts.start_cluster --config servers_level3.json

# 2. Başka bir terminalde: komutlar key'in sahibine gider
python -m client.client --cluster servers_level3.json SET k1 merhaba
python -m client.client --cluster servers_level3.json GET k1
python -m client.client --cluster servers_level3.json            # shell; STATS toplamı ve sunucu başına sayıları gösterir

# 3. Demo: 600 key, iki client, bir sunucuyu kapatma
python -m scripts.demo_level3                  # ring, 50 sanal düğüm
python -m scripts.demo_level3 --vnodes 1       # dengesiz: bir sunucu dolar (ERR FULL)
python -m scripts.demo_level3 --placement modn # hash mod N ile karşılaştırma

# 4. Testler
python -m unittest discover -s tests -t .
```

Level 2 kümesi (`servers.json`) değişmeden çalışmaya devam eder.

### Bilmeniz gerekenler

- **Aynı yapılandırma dosyası** her sunucuda ve client'ta kullanılır; farklı dosyalar farklı ring demektir.
  Yanlış sunucuya giden istek `ERR WRONG_NODE <port>` ile düzeltilir (client bir kez yönlenir).
- **Failover yok:** bir sunucu kapanırsa onun key'leri okunamaz ve yazılamaz. Bu, Level 4'ün gerekçesidir.
- **Kapasite eşit dağılmaz:** ilk dolan sunucu sınırı belirler; 3 × 256 = 768 yalnızca teorik üst sınırdır.
- **Sunucu sayısı değişince key'ler taşınmaz:** yeni yapılandırmayla açılan küme boştur. Yer değiştirme
  oranı bu yüzden çevrimdışı ölçülür (`tests/measure_rebalance.py`).
- Protokol ayrıntıları: `docs/protokol.md`, sürüm 1.2.

## Level 4: sharding + replikasyon (N = 2)

Level 3'te her key tek bir sunucudaydı: bir sunucu kapanınca key'lerin yaklaşık üçte biri
okunamıyordu. Level 4'te her key ring'de saat yönündeki **ilk iki farklı sunucuda** durur
(sahip + yedek). Bir sunucu kapanınca bütün key'ler okunabilir ve yazılabilir kalır.

### Çalıştırma

```bash
# 1. Kümeyi başlat (servers_level4.json: 5000, 5001, 5002, "replicas": 2)
python -m scripts.start_cluster --config servers_level4.json

# 2. Başka bir terminalde: komutlar key'in sahibine, sahip kapalıysa yedeğe gider
python -m client.client --cluster servers_level4.json SET k1 merhaba
python -m client.client --cluster servers_level4.json GET k1
python -m client.client --cluster servers_level4.json            # shell; STATS kopyaları da sayar

# 3. Demo: 250 key, bir sunucuyu kapat, kapalıyken yaz, yeniden başlat
python -m scripts.demo_level4
python -m scripts.demo_level4 --verbose        # her key için cevabı kimin verdiği

# 4. Gecikme: replicas 1 ve 2, ve sahip kapalıyken GET (failover bedeli)
python -m tests.measure_latency --level 4
```

`servers.json` (Level 2) ve `servers_level3.json` (Level 3) değişmeden çalışmaya devam eder.
`"replicas"` alanı olmayan bir dosya `replicas = 1` demektir, yani Level 3.

### Bilmeniz gerekenler

- **Kopya sayısı yalnızca dosyadan okunur** (`"replicas"`). Client'ta `--replicas` seçeneği yoktur:
  client ve sunucuların paylaştığı tek şey dosyadır, ikinci bir ayar yalnızca onunla çelişebilirdi.
- **Failover client'tadır:** client önce sahibi dener; bağlanamazsa, zaman aşımı olursa ya da sahip
  `ERR SYNCING` derse (yeniden başladı, toparlanıyor) yedeğe gider. `NOT_FOUND` ya da `ERR FULL` gibi
  normal cevaplar failover sebebi değildir.
- **`STATS` kopyaları da sayar:** 250 key → toplam yaklaşık 500.
- **Kapasite yarıya iner:** 3 sunucuda teorik üst sınır 3 × 256 / 2 = 384 key; pratikte ilk `ERR FULL`
  yaklaşık 366'da gelir. Demo bu yüzden 600 değil 250 key kullanır.
- **Windows'ta failover yavaştır:** Windows reddedilen bir bağlantıyı yaklaşık 2 sn bekletir. Sahip
  kapalıyken her `GET` bu kadar gecikir (`measure_latency --level 4` bunu ayrıca ölçer).
- **Okuma tek kopyadan yapılır:** yedek geride kaldıysa eski değer okunabilir (bilinen sınır, raporda).
- Protokol ayrıntıları: `docs/protokol.md`, sürüm 1.3 (Level 5 için 1.4).


## Level 5: arıza tespiti, leader seçimi, kendini onarma

Level 4'te bir sunucu çökünce key'lerinin bir kısmı **tek kopyada** kalıyordu ve bunu kimse fark
etmiyordu; sunucu geri gelmezse ikinci bir arıza o key'leri siliyordu. Level 5'te sunucular bunu
kendileri halleder:

1. **Heartbeat:** her sunucu diğerlerine 500 ms'de bir `PING` atar; üst üste 3 cevapsız → "düştü".
2. **Leader seçimi (Raft-lite):** sunucular `VOTE` ile bir leader seçer; leader 500 ms'de bir `LEAD`
   gönderir. Leader düşerse birkaç saniye içinde yenisi seçilir (daha büyük bir *term* ile).
3. **View ve onarım:** leader "kümede şu an kimler var" kararını (`VIEW`) duyurur. Her sunucu eksik
   kopyaları yeni sahiplere gönderir: birkaç saniye sonra her key yine **iki kopyada**. Düşen sunucu
   geri gelince view'a geri alınır ve kendi key'lerini çeker.

### Çalıştırma

```bash
# 1. Kümeyi başlat (servers_level5.json = servers_level4.json + "self_healing": true)
python -m scripts.start_cluster --config servers_level5.json

# 2. Başka bir terminalde: şu an leader kim? (özet + her sunucunun gördüğü)
python -m client.client --cluster servers_level5.json LEADER
python -m client.client --cluster servers_level5.json            # shell: SET, GET, STATS, LEADER

# 3. Demo: 200 key, leader'ı kapat -> yeni leader, her key yine 2 kopyada -> geri başlat
python -m scripts.demo_level5
python -m scripts.demo_level5 --stop follower   # leader olmayan bir sunucuyu kapat

# 4. Ölçümler
python -m tests.measure_detection               # arıza tespit süresi, yanlış alarm (Öğrenci1)
python -m tests.measure_election                # yeni leader süresi, seçim güvenliği (Öğrenci2)
python -m tests.measure_repair                  # 2 kopyaya dönüş süresi, kapasite (Öğrenci3)
```

`"self_healing"` alanı olmayan bir dosya `false` demektir: `servers_level4.json` Level 4 gibi
çalışmaya devam eder (PING yok, seçim yok, onarım yok).

### Bilmeniz gerekenler

- **`LEADER` client'ta her sunucuya sorulur.** Tek satırlık cevap, en büyük term'i bilen sunucunun
  gördüğü leader'dır: leader düştükten hemen sonra bazı sunucular birkaç yüz ms boyunca eski leader'ı
  (eski term'le) söyler; daha büyük term her zaman daha yeni bilgidir. `LEADER NONE <term>`: seçim sürüyor.
- **Aynı term'de iki leader olamaz:** her sunucu bir term'de en fazla bir oy verir, çoğunluk 3'te 2'dir.
- **Kapasite:** 3 sunucudan biri düşünce kalan ikisi **her** key'i tutar; onarım en fazla 256 key'e
  kadar tam başarılı olur. Demo bu yüzden 200 key kullanır.
- **Temizlik yok:** düşen sunucu geri gelince diğerleri fazladan kopyaları silmez; `STATS` toplamı
  2 × key'den büyük kalır (demo bunu gösterir).
- **Raft-lite:** yalnızca seçim var; log replikasyonu ve term'in diske yazılması yok (veriyi Level 4
  replikasyonu taşır). Yeniden başlayan sunucu term 0'dan başlar ve ilk `LEAD` ile öğrenir.
- Protokol ayrıntıları: `docs/protokol.md`, sürüm 1.4. Tasarım kararları: `docs/notlar.md`.
