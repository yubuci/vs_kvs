# Verteilter Key-Value-Store

Projekt für *Verteilte Systeme* (INF511), Wintersemester 2026, Türkisch-Deutsche Universität.
Aufgabe: DTS-WS26-P01.

**Stand:** Alle fünf Level sind umgesetzt und getestet (577 Unit- und Integrationstests, Windows 11 und Linux).

| Level | Thema | Konfiguration |
|---|---|---|
| 1 | Ein Server, viele gleichzeitige Clients, max. 256 Einträge | `--port` |
| 2 | Primary-Backup-Replikation (3 Kopien) | `servers.json` |
| 3 | Sharding mit Consistent Hashing (Hash-Ring, virtuelle Knoten) | `servers_level3.json` |
| 4 | Sharding + Replikation: jeder Key auf zwei Servern, Failover im Client | `servers_level4.json` |
| 5 | Fehlererkennung, Leaderwahl, Selbstheilung | `servers_level5.json` |

## Voraussetzungen

- Python 3.11 oder neuer
- keine externen Bibliotheken (nur `tests/plot_figures.py`, das die Abbildungen für den Bericht zeichnet, braucht `matplotlib`)

Alle Befehle werden im Wurzelverzeichnis des Projekts ausgeführt.

## Protokoll in Kürze

Textzeilen über TCP, UTF-8, eine Anfrage und eine Antwort pro Zeile.

| Befehl | Antwort |
|---|---|
| `SET <key> <value>` | `OK` oder `ERR KEY` / `ERR VALUE` / `ERR FULL` |
| `GET <key>` | `VALUE <value>` oder `NOT_FOUND` |
| `STATS` | `STATS <Anzahl der Einträge>` |
| `LEADER` (Level 5) | `LEADER <term> <port>` oder `LEADER NONE <term>` |

Grenzen: Key 1–16 Zeichen ohne Leerzeichen, Value 1–4080 Zeichen, höchstens 256 Einträge pro Server.
Im Cluster kann ein Server außerdem `ERR NOT_PRIMARY <port>` (Level 2), `ERR WRONG_NODE <port>`
(ab Level 3) oder `ERR SYNCING` (ab Level 4, Server holt noch Daten nach) antworten; der Client
behandelt diese Antworten selbst. Das vollständige Protokoll (Version 1.4, einschließlich der
Nachrichten zwischen den Servern `REPL`, `SYNC`, `PING`, `VOTE`, `LEAD`, `VIEW`) steht in
[docs/protokol.md](docs/protokol.md).

## Level 1: ein Server

```
python -m server.server --port 5000
```

Beenden mit `Strg+C`. Einzelbefehl oder interaktive Shell (beenden mit `exit`):

```
python -m client.client --port 5000 SET stadt1 Istanbul
python -m client.client --port 5000 GET stadt1
python -m client.client --port 5000
kvs> SET stadt2 Bursa und Umgebung
OK
kvs> STATS
STATS 2
```

Der Store prüft die Kapazität und schreibt unter einem Lock. Fügen 300 Clients gleichzeitig ein,
gibt es genau 256 `OK` und 44 `ERR FULL` (`python -m tests.load_test`; warum der Lock nötig ist:
`python -m tests.race_demo`).

## Level 2: Primary-Backup-Cluster

Ein Primary und zwei Backups (`servers.json`). Der Primary kopiert jedes `SET` auf beide Backups
(`REPL`), bevor er `OK` antwortet.

```
python -m scripts.start_cluster                      # startet alle drei (servers.json)
python -m client.client --servers servers.json SET stadt1 Istanbul
python -m client.client --servers servers.json GET stadt1
```

- `SET` geht an den Primary; `GET` und `STATS` gehen an den ersten erreichbaren Server.
- Ist der Primary nicht erreichbar, schlägt `SET` fehl (Exit-Code 2); `GET` beantwortet weiter ein Backup.
  Einen automatischen Primary-Wechsel gibt es in Level 2 nicht.
- Ein neu gestartetes Backup holt den aktuellen Datenstand vom Primary (`SYNC`).

## Level 3: Sharding mit Consistent Hashing

Jeder Key liegt auf genau einem Server; welcher, bestimmt ein Hash-Ring mit virtuellen Knoten
(`common/ring.py`). Die drei Server halten zusammen mehr als 256 Einträge. Replikation ist aus.

```
python -m scripts.start_cluster --config servers_level3.json
python -m client.client --cluster servers_level3.json SET k1 hallo
python -m client.client --cluster servers_level3.json            # Shell; STATS zeigt Summe und Werte pro Server

python -m scripts.demo_level3                  # 600 Keys, zwei Clients, ein Server wird gestoppt
python -m scripts.demo_level3 --vnodes 1       # unausgeglichen: ein Server läuft voll (ERR FULL)
python -m scripts.demo_level3 --placement modn # Vergleich mit Hash mod N
```

- Server und Client müssen **dieselbe Datei** verwenden. Eine Anfrage an den falschen Server wird mit
  `ERR WRONG_NODE <port>` beantwortet, und der Client folgt dem Hinweis einmal.
- **Kein Failover:** Fällt ein Server aus, sind seine Keys weder lesbar noch schreibbar (Motivation für Level 4).
- Die Kapazität verteilt sich nicht gleichmäßig: Der erste volle Server bestimmt die Grenze.
- Ändert sich die Zahl der Server, werden keine Keys verschoben; der Anteil der verschobenen Keys wird
  offline berechnet (`python -m tests.measure_rebalance`).

## Level 4: Sharding + Replikation (N = 2)

Jeder Key liegt auf den **ersten zwei verschiedenen Servern** im Uhrzeigersinn auf dem Ring
(Owner + Backup). Fällt ein Server aus, bleibt jeder Key lesbar und schreibbar.

```
python -m scripts.start_cluster --config servers_level4.json
python -m client.client --cluster servers_level4.json SET k1 hallo
python -m client.client --cluster servers_level4.json GET k1

python -m scripts.demo_level4                  # 250 Keys, Server stoppen, währenddessen schreiben, neu starten
python -m scripts.demo_level4 --verbose        # wer welchen Key beantwortet hat
python -m scripts.demo_rollback                # ein Schreibvorgang wird zurückgenommen, wenn der andere Owner voll ist
```

- Die Zahl der Kopien steht nur in der Datei (`"replicas": 2`); fehlt das Feld, gilt 1 (Level 3).
- **Failover im Client:** Er versucht zuerst den Owner und wechselt zum Backup, wenn keine Verbindung
  zustande kommt, eine Zeitüberschreitung eintritt oder `ERR SYNCING` kommt. Normale Antworten wie
  `NOT_FOUND` oder `ERR FULL` sind kein Grund für einen Failover.
- Schreibvorgänge werden mit einer Lamport-artigen Sequenznummer geordnet, sodass beide Kopien denselben
  neuesten Wert behalten. Antwortet der zweite Owner mit `ERR FULL`, nimmt der erste seinen Schreibvorgang
  zurück (keine halb geschriebenen Keys).
- Ein neu gestarteter Server antwortet `ERR SYNCING`, solange er seine Keys von den anderen Ownern holt.
- `STATS` zählt Kopien (250 Keys → etwa 500). Die Kapazität halbiert sich: theoretische Grenze
  3 × 256 / 2 = 384, in der Praxis kommt das erste `ERR FULL` bei etwa 366.
- Unter Windows dauert eine abgelehnte Verbindung etwa 2 s; ein `GET`, dessen Owner ausgefallen ist,
  ist entsprechend langsamer (`python -m tests.measure_latency --level 4`).

## Level 5: Fehlererkennung, Leaderwahl, Selbstheilung

In Level 4 blieben die Keys eines abgestürzten Servers auf **einer Kopie**, bis er zurückkam, und
niemand bemerkte es. In Level 5 erledigen die Server das selbst:

1. **Heartbeat:** Jeder Server schickt den anderen alle 500 ms ein `PING`; 3 unbeantwortete in Folge → „ausgefallen“.
2. **Leaderwahl (Raft-lite):** Die Server wählen mit `VOTE` einen Leader (eine Stimme pro Term, Mehrheit
   2 von 3, zufälliges Timeout 1,5–3 s). Der Leader sendet alle 500 ms `LEAD`; fällt er aus, wird ein neuer
   mit höherem Term gewählt.
3. **View und Reparatur:** Der Leader gibt bekannt, welche Server gerade leben (`VIEW`). Jeder Server
   schickt fehlende Kopien an die neuen Owner; nach etwa zwei Sekunden liegt jeder Key wieder auf
   **zwei Servern**. Ein zurückkehrender Server wird wieder in die View aufgenommen und holt seine Keys.

```
python -m scripts.start_cluster --config servers_level5.json
python -m client.client --cluster servers_level5.json LEADER     # wer ist Leader? (Zusammenfassung + Sicht jedes Servers)

python -m scripts.demo_level5                  # 200 Keys, Leader stoppen -> neuer Leader, wieder zwei Kopien -> Neustart
python -m scripts.demo_level5 --stop follower  # einen Server stoppen, der nicht Leader ist
```

- `servers_level5.json` ist `servers_level4.json` plus `"self_healing": true`. Ohne dieses Feld verhält
  sich der Cluster genau wie in Level 4 (kein PING, keine Wahl, keine Reparatur).
- Der Client fragt jeden Server nach `LEADER` und meldet den Leader, den der Server mit dem **höchsten Term**
  sieht: Kurz nach einem Ausfall nennen manche Server noch einige hundert Millisekunden lang den alten Leader.
- **Zwei Leader im selben Term sind unmöglich:** eine Stimme pro Term und eine Mehrheit von 2 aus 3.
- **Raft-lite:** nur der Wahlteil von Raft; keine Log-Replikation und kein Term auf der Festplatte
  (die Daten trägt die Replikation aus Level 4).
- Fällt einer von drei Servern aus, halten die zwei verbleibenden **jeden** Key; die Reparatur ist daher nur
  bis 256 Keys vollständig (die Demo verwendet 200).
- **Kein Aufräumen:** Nach der Rückkehr eines Servers behalten die anderen ihre zusätzlichen Kopien;
  `STATS` bleibt über 2 × Keys.

## Messergebnisse

Gleicher Rechner (Loopback), Windows 11 und Linux; Details und alle Rohwerte in `docs/notlar.md`.

| Level | Messung | Ergebnis |
|---|---|---|
| 2 | `SET`-Latenz mit 1 / 2 / 3 Kopien (Median) | 0,03 / 0,06 / 0,09 ms (≈ 1× / 2× / 3×) |
| 3 | verschobene Keys bei 3 → 4 Servern, 10.000 Keys | mod N 75 % (davon 5.046 zwischen alten Servern); Ring mit 50 vnodes 18–26 %, alle zum neuen Server |
| 4 | nicht lesbare Keys bei einem ausgefallenen Server | Level 3: ≈ 33 % → Level 4: **0 %** (Vorhersage = Messung, 24/24) |
| 4 | erstes `ERR FULL` (50 vnodes) | 728 Keys (1 Kopie) → 366 Keys (2 Kopien) |
| 5 | Zeit bis zur Fehlererkennung (Median) | 1,29 s Linux, 1,58 s Windows; 0 Fehlalarme bei ~20.000–25.000 Anfragen/s |
| 5 | neuer Leader nach Ausfall des Leaders (Median, 10 Läufe) | 1,63 s Linux, 2,05 s Windows; kein Split Vote, nie zwei Leader im selben Term |
| 5 | wieder zwei Kopien (Median) | Follower ausgefallen: ~1,5 s Linux, 1,81 s Windows; Leader ausgefallen: ~1,7 s Linux, 2,40 s Windows |

## Tests und Messungen

```
python -m unittest discover -s tests -t .          # alle Unit- und Integrationstests (~8 min unter Windows)

python -m tests.load_test                          # Level 1: 300 gleichzeitige Clients
python -m tests.measure_latency                    # Level 2: SET-Latenz je Anzahl Kopien
python -m tests.measure_rebalance                  # Level 3: verschobene Keys und Verteilung (offline)
python -m tests.measure_first_full --replicas 1 2  # Level 3/4: wann kommt das erste ERR FULL?
python -m tests.measure_availability               # Level 4: nicht lesbare Keys bei ausgefallenen Servern
python -m tests.measure_detection                  # Level 5: Erkennungszeit, Fehlalarme
python -m tests.measure_election                   # Level 5: Wahldauer, Sicherheit (Vorhersage vs. Messung)
python -m tests.measure_repair --csv docs/messung_selbstheilung.csv   # Level 5: Zeit bis zu zwei Kopien, Kapazität
python -m tests.plot_figures                       # Abbildungen für den Bericht -> docs/figures/ (braucht matplotlib)
```

Die meisten Messskripte berechnen zuerst eine **Vorhersage** ohne Server und messen dann echte Server;
`--offline` führt nur die Vorhersage aus, `--csv DATEI` speichert die Rohwerte.

## Projektstruktur

```
common/protocol.py     Konstanten, Validierung, Parsen und Formatieren aller Nachrichten (Protokoll 1.4)
common/config.py       Cluster-Dateien lesen und prüfen
common/ring.py         Platzierung der Keys: Hash-Ring mit virtuellen Knoten, Hash mod N, Owner für N Kopien
server/server.py       TCP-Server, ein Thread pro Verbindung; verbindet alle Teile
server/store.py        Speicher im RAM mit Lock (max. 256 Einträge)
server/replication.py  Schreibvorgänge an die anderen Owner kopieren (REPL), Rollback bei ERR FULL
server/sync.py         Daten nach einem Neustart von anderen Servern holen (SYNC)
server/heartbeat.py    Fehlerdetektor (PING / PONG)
server/election.py     Leaderwahl (VOTE / LEAD, Raft-lite)
server/repair.py       View, Selbstreparatur und Wiederaufnahme (VIEW)
client/client.py       Client: Einzelbefehl, Shell, Level-2- und Sharding-Modus, Failover, LEADER
scripts/               start_cluster, Demos für Level 3–5, Rollback-Demo, erklärende Abbildungen
tests/                 Unit- und Integrationstests, Lasttest, Messskripte, Abbildungen für den Bericht
servers*.json          Cluster-Dateien für Level 2–5 (Ports 5000–5002)
docs/protokol.md       Protokollbeschreibung
docs/notlar.md         Projekttagebuch: Entscheidungen, Probleme, Messungen (auf Türkisch)
docs/figures/          Abbildungen für den Bericht
```

## Bekannte Einschränkungen

- Die Daten liegen nur im RAM; ein gestoppter Server verliert sie und bekommt sie nur von anderen Servern zurück.
- Gelesen wird von einer Kopie: Kurz nach einem Ausfall kann ein veralteter Wert gelesen werden.
- Level 5 verkraftet den Ausfall **eines** von drei Servern; fallen zwei aus, hat der letzte keine Mehrheit und keinen Leader.
- Der Fehlerdetektor kann einen langsamen Server nicht von einem abgestürzten unterscheiden (eine lange Pause sieht wie ein Absturz aus).
- Zusätzliche Kopien werden nach einer Rückkehr nicht gelöscht.
- Keine Authentifizierung und keine Verschlüsselung (laut Aufgabenstellung nicht verlangt).
