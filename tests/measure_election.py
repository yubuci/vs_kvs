"""
Leader seçim süresi ve seçim güvenliği ölçümü (Level 5, Öğrenci2).

Bölüm 1, tahmin (sunucusuz): tests/test_election.py'deki Sim ile, yani gerçek Election kodu,
sahte saat ve sahte ağla. Leader düştükten sonra yeni leader'ın tüm sunucularca bilinmesine
kadar geçen süre; 200 senaryo, plandaki değerler (seçim süresi 1,5–3 sn, LEAD 0,5 sn'de bir).

Bölüm 2, ölçüm (gerçek küme): "self_healing": true ile üç gerçek sunucu. Her tekrarda:
  1. Herkesin aynı leader'ı söylemesi beklenir (LEADER komutu, protokol 1.4).
  2. Rastgele bir an (0–0,5 sn, yani heartbeat aralığının rastgele bir yeri) beklenir ve leader
     öldürülür (stop_server: kill, çökme benzetimi).
  3. Hayatta kalan iki sunucuya 20 ms'de bir LEADER sorulur. "Yeni leader" = ikisi de AYNI
     canlı sunucuyu, eski term'den büyük bir term'le söylüyor. Süre = o an − öldürme anı.
  4. Öldürülen sunucu yeniden başlatılır ve o da yeni leader'ı söyleyene kadar beklenir.
Ölçüm boyunca bütün LEADER cevapları kaydedilir: aynı term'de iki FARKLI leader görülürse
seçim güvenliği bozulmuş demektir (beklenen: hiç).

Beklenen (bölüm 1 ile aynı mantık): son LEAD'den sonra 1,5–3 sn içinde bir follower aday olur;
leader bu LEAD'den en fazla 0,5 sn sonra öldü, yani öldürmeden sonra ~1,0–3,0 sn. Gerçek ölçüm
buna ağ gecikmesi ve 20 ms'lik yoklama aralığı kadar ekler. "term atlaması" > 1 ise ilk seçim
turu sonuçsuz kalmış (split vote) demektir.

Çalıştırma (depo kökünden):
    python -m tests.measure_election --offline           # yalnızca tahmin (saniyeler)
    python -m tests.measure_election                     # tahmin + 10 tekrar (~1 dk)
    python -m tests.measure_election --reps 20 --csv election.csv
"""

import argparse
import csv
import json
import os
import random
import statistics
import tempfile
import time

from client.client import KVClient, KVError
from common.protocol import parse_leader
from scripts.start_cluster import (
    ClusterError, restart_server, start_cluster, stop_cluster, stop_server, wait_synced,
)

HOST = "127.0.0.1"
POLL = 0.02            # sn; LEADER yoklama aralığı (ölçümün çözünürlüğü)
ASK_TIMEOUT = 0.3      # sn; tek bir LEADER sorusunun cevabını en fazla bu kadar bekle
LEADER_LIMIT = 15.0    # sn; bu sürede yeni leader yoksa tekrar başarısız sayılır
SIM_RUNS = 200


# ---------------------------------------------------------------------------
# Bölüm 1: tahmin (gerçek Election kodu, sahte saat ve ağ)
# ---------------------------------------------------------------------------

def predict(runs=SIM_RUNS, seed=1000):
    """Leader düşünce yeni leader'a kadar geçen süreler (sn), Sim ile. Dönüş: liste."""
    from tests.test_election import HB, Sim     # yalnızca tahminde gerekli (unittest modülü)
    times = []
    for i in range(runs):
        sim = Sim(seed=seed + i)
        sim.run_until(lambda: sim.one_leader() is not None, 10)
        sim.run(HB * random.Random(seed + i).uniform(1.0, 2.0))   # leader en az bir LEAD göndersin
        sim.down.add(sim.one_leader())
        times.append(sim.run_until(lambda: sim.one_leader() is not None, 10))
    return [t for t in times if t is not None]


# ---------------------------------------------------------------------------
# Bölüm 2: gerçek küme
# ---------------------------------------------------------------------------

def ask_leader(port):
    """(term, leader_port | None) ya da ulaşılamazsa / cevap bozuksa None."""
    try:
        with KVClient(HOST, port, timeout=ASK_TIMEOUT) as c:
            return parse_leader(c.send_command("LEADER"))
    except KVError:
        return None


class Observer:
    """Bütün LEADER cevaplarını kaydeder: term -> o term'de söylenen leader portları."""

    def __init__(self):
        self.by_term = {}
        self.answers = 0

    def poll(self, ports):
        """Portlara sor, cevapları kaydet ve döndür ({port: cevap})."""
        result = {}
        for p in ports:
            answer = ask_leader(p)
            result[p] = answer
            if answer is not None:
                self.answers += 1
                term, leader = answer
                if leader is not None:
                    self.by_term.setdefault(term, set()).add(leader)
        return result

    def violations(self):
        """Aynı term'de birden fazla leader görülen term'ler (beklenen: boş)."""
        return {term: leaders for term, leaders in self.by_term.items() if len(leaders) > 1}


def agreed(answers, alive, newer_than=0):
    """Bütün canlı sunucular aynı canlı leader'ı, newer_than'dan büyük aynı term'le söylüyorsa (term, port)."""
    values = {answers.get(p) for p in alive}
    if len(values) != 1:
        return None
    value = values.pop()
    if value is None or value[1] not in alive or value[0] <= newer_than:
        return None
    return value


def wait_agreed(observer, alive, newer_than=0, limit=LEADER_LIMIT):
    """Herkes aynı leader'ı söyleyene kadar yokla. Dönüş: ((term, port), geçen süre) ya da (None, limit)."""
    start = time.monotonic()
    while time.monotonic() - start < limit:
        found = agreed(observer.poll(alive), alive, newer_than)
        if found:
            return found, time.monotonic() - start
        time.sleep(POLL)
    return None, limit


def write_config(path, ports):
    data = {"placement": "ring", "vnodes": 50, "replicas": 2, "self_healing": True,
            "servers": [{"host": HOST, "port": p} for p in ports]}
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def measure(base_port, reps, seed=None):
    """reps kez leader'ı öldür; her tekrar için bir satır (dict). Ayrıca Observer'ı döndürür."""
    rng = random.Random(seed)
    ports = [base_port + i for i in range(3)]
    observer = Observer()
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "cluster.json")
        write_config(path, ports)
        servers = [{"host": HOST, "port": p} for p in ports]
        running = start_cluster(servers, cluster_file=path, quiet=True)
        try:
            for p in ports:
                if not wait_synced(HOST, p):
                    raise ClusterError(f"{p} açılışta hazır olmadı")
            current, first = wait_agreed(observer, ports)
            if current is None:
                raise ClusterError("başlangıçta ortak bir leader seçilmedi")
            print(f"  başlangıç: leader {current[1]}, term {current[0]} ({first:.2f} sn içinde görüldü)", flush=True)

            for rep in range(1, reps + 1):
                old_term, victim = current
                time.sleep(rng.uniform(0.0, 0.5))              # heartbeat aralığının rastgele bir anı
                stop_server(running, victim)
                t_kill = time.monotonic()
                alive = [p for p in ports if p != victim]
                current, _ = wait_agreed(observer, alive, newer_than=old_term)
                took = time.monotonic() - t_kill
                if current is None:
                    rows.append({"rep": rep, "killed": victim, "old_term": old_term, "new_term": "",
                                 "new_leader": "", "seconds": "", "term_jump": ""})
                    print(f"  {rep:>2}: {victim} öldürüldü -> {LEADER_LIMIT:g} sn içinde yeni leader YOK", flush=True)
                    break
                rows.append({"rep": rep, "killed": victim, "old_term": old_term, "new_term": current[0],
                             "new_leader": current[1], "seconds": round(took, 3),
                             "term_jump": current[0] - old_term})
                print(f"  {rep:>2}: leader {victim} (term {old_term}) öldürüldü -> yeni leader {current[1]}, "
                      f"term {current[0]}, {took:.2f} sn", flush=True)

                # Öldürüleni geri getir; o da yeni leader'ı tanıyana kadar bekle (bir sonraki tekrar temiz başlasın)
                restart_server(running, victim, quiet=True)
                wait_synced(HOST, victim)
                back, _ = wait_agreed(observer, ports, newer_than=old_term)
                if back is None:
                    raise ClusterError(f"{victim} yeniden başladıktan sonra ortak leader yok")
                current = back
        finally:
            stop_cluster(running)
    return rows, observer


def summary(values):
    if not values:
        return "–"
    return (f"medyan {statistics.median(values):.2f} sn (en az {min(values):.2f}, "
            f"en çok {max(values):.2f}, n = {len(values)})").replace(".", ",")


def main():
    parser = argparse.ArgumentParser(description="Level 5: leader seçim süresi ve seçim güvenliği")
    parser.add_argument("--reps", type=int, default=10, help="leader'ı öldürme sayısı (varsayılan 10)")
    parser.add_argument("--base-port", type=int, default=5400, help="ilk port (varsayılan 5400)")
    parser.add_argument("--offline", action="store_true", help="yalnızca tahmin; sunucu başlatma")
    parser.add_argument("--seed", type=int, default=None, help="öldürme anları için rastgele tohum")
    parser.add_argument("--csv", default=None, help="tekrarları bu dosyaya yaz")
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps en az 1 olmalı")

    predicted = predict()
    print(f"Tahmin (Sim, {SIM_RUNS} senaryo, seçim süresi 1,5–3 sn, LEAD 0,5 sn): {summary(predicted)}")
    if args.offline:
        return

    print(f"\nÖlçüm: 3 sunucu, portlar {args.base_port}-{args.base_port + 2}, {args.reps} tekrar")
    try:
        rows, observer = measure(args.base_port, args.reps, args.seed)
    except ClusterError as e:
        raise SystemExit(f"Hata: {e}")

    times = [r["seconds"] for r in rows if r["seconds"] != ""]
    jumps = [r["term_jump"] for r in rows if r["term_jump"] != ""]
    print("\n| Tekrar | Öldürülen leader | Eski term | Yeni leader | Yeni term | Süre (sn) |")
    print("|---|---|---|---|---|---|")
    for r in rows:
        secs = f"{r['seconds']:.2f}".replace(".", ",") if r["seconds"] != "" else "–"
        print(f"| {r['rep']} | {r['killed']} | {r['old_term']} | {r['new_leader'] or '–'} | "
              f"{r['new_term'] or '–'} | {secs} |")
    print(f"\nTahmin: {summary(predicted)}")
    print(f"Ölçüm:  {summary(times)}")
    extra = sum(1 for j in jumps if j > 1)
    print(f"Term atlaması > 1 (ilk tur sonuçsuz, split vote): {extra}/{len(jumps)}")
    bad = observer.violations()
    print(f"Seçim güvenliği: {observer.answers} LEADER cevabı, {len(observer.by_term)} farklı term; "
          + ("aynı term'de iki leader HİÇ görülmedi." if not bad else f"İHLAL: {bad}"))

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["rep", "killed", "old_term", "new_term", "new_leader",
                                                   "seconds", "term_jump"])
            writer.writeheader()
            writer.writerows(rows)
        print(f"CSV: {args.csv}")
    if bad or len(times) < len(rows):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
