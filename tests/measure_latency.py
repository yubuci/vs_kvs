"""
Gecikme ölçümü: replikasyonun SET süresine etkisi (Level 2, rapor bölüm 5).

Üç düzen ölçülür; her biri için yeni bir küme başlatılır:
    1 kopya  tek sunucu, rolsüz (Level 1 davranışı, replikasyon yok)
    2 kopya  primary + 1 backup
    3 kopya  primary + 2 backup

Tek bir client, tek bir bağlantı üzerinden SET'leri SIRAYLA gönderir ve her birinin
gidiş-dönüş süresini ölçer. Replikasyon senkron olduğu için primary, OK'yi ancak
backup'lar REPL'e cevap verdikten sonra döner; fark doğrudan bu süreye yansır.

Çalıştırma (depo kökünden):
    python -m tests.measure_latency
    python -m tests.measure_latency --n 2000 --value-size 4080 --repeat 3
    python -m tests.measure_latency --csv sonuc.csv

Sonuçlar makineye ve işletim sistemine bağlıdır; rapora yazarken ölçümün yapıldığı
sistem (çıktının başında yazar) de belirtilmeli.

Level 4 modu (--level 4, plan bölüm 6 Aşama C):
    python -m tests.measure_latency --level 4
    python -m tests.measure_latency --level 4 --n 500 --down-n 20 --csv level4.csv

Üç sunuculu bir sharding kümesinde replicas = 1 (Level 3) ve replicas = 2 (Level 4) için SET ve
GET gecikmesi ölçülür. replicas = 2'de ayrıca bir sunucu kapatılır ve SAHİBİ kapalı olan key'lerin
GET süresi ölçülür: bu, failover'ın bedelidir (client önce sahibi dener, bağlanamayınca yedeğe gider).
Windows reddedilen bir bağlantıyı yaklaşık 2 sn bekletir (Level 2'de ölçüldü); bu yüzden
--down-n küçük tutulur ve bu satır tabloda ayrıca yorumlanmalıdır (plan bölüm 11).
"""

import argparse
import csv
import json
import os
import platform
import socket
import statistics
import sys
import tempfile
import time

from client.client import KVClient, ShardedClient
from common.protocol import MAX_KEYS, RESP_OK
from common.ring import node_id
from scripts.start_cluster import start_cluster, stop_cluster

try:
    from common.ring import make_owners
except ImportError:
    from client.client import make_owners     # TODO(Level 4): TEMPORARY, remove when level4-server is in main

HOST = "127.0.0.1"
KEY_POOL = 200      # key'ler bu havuzda döner (256 sınırının altında); sonrakiler güncellemedir


def free_ports(n):
    """İşletim sisteminden n tane boş port alır (açık bir kümeyle çakışmasın)."""
    socks, ports = [], []
    for _ in range(n):
        s = socket.socket()
        s.bind((HOST, 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports


def build_servers(copies):
    """copies=1: tek rolsüz sunucu; copies>=2: 1 primary + (copies-1) backup."""
    ports = free_ports(copies)
    if copies == 1:
        return [{"host": HOST, "port": ports[0]}], False
    servers = [{"host": HOST, "port": ports[0], "role": "primary"}]
    servers += [{"host": HOST, "port": p, "role": "backup"} for p in ports[1:]]
    return servers, True


def measure(port, n, warmup, value):
    """Aynı bağlantı üzerinden warmup + n SET gönderir; ölçülen n sürenin listesini (ms) döndürür.

    Isınma (warmup) SET'leri ölçülmez: ilk istekler bağlantı kurulumu, Python'un
    ilk çağrıları ve backup bağlantılarının tembel açılması yüzünden yavaştır.
    """
    times = []
    with KVClient(HOST, port, timeout=10) as c:
        for i in range(warmup + n):
            line = f"SET k{i % KEY_POOL:03d} {value}"
            t0 = time.perf_counter()
            response = c.send_command(line)
            dt = (time.perf_counter() - t0) * 1000.0
            if response != RESP_OK:
                raise RuntimeError(f"beklenmeyen cevap: {response!r}")
            if i >= warmup:
                times.append(dt)
    return times


def summarize(times):
    """Ortalama, medyan, p95, en küçük ve en büyük (ms)."""
    s = sorted(times)
    p95 = s[min(len(s) - 1, int(round(0.95 * len(s))) - 1)]
    return {
        "mean": statistics.fmean(s),
        "median": statistics.median(s),
        "p95": p95,
        "min": s[0],
        "max": s[-1],
    }


# ---------------------------------------------------------------------------
# Level 4 modu: sharding kümesinde replicas 1 ve 2, ve sahip kapalıyken GET
# ---------------------------------------------------------------------------

LEVEL4_SERVERS = 3


def write_level4_config(path, servers, replicas):
    """Geçici bir sharding dosyası yazar. Sunucular replicas değerini bu dosyadan okur (plan 3.6)."""
    data = {"placement": "ring", "vnodes": 50, "replicas": replicas,
            "servers": [{"host": s["host"], "port": s["port"]} for s in servers]}
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def timed(client, line, expected):
    """Tek bir komutun gidiş-dönüş süresi (ms). Beklenmeyen cevapta hata: yanlış ölçümü sessizce yazmayalım."""
    t0 = time.perf_counter()
    response = client.send_command(line)
    dt = (time.perf_counter() - t0) * 1000.0
    if response != expected:
        raise RuntimeError(f"{line[:30]!r}: beklenmeyen cevap {response!r} (beklenen {expected!r})")
    return dt


def measure_level4_cluster(replicas, args, value):
    """Bir küme başlatır; {"set": [...], "get": [...], "get_owner_down": [...]} süre listelerini (ms) döndürür.

    SET ve GET aynı ShardedClient ile, sahipler AÇIKKEN ölçülür (normal durum). replicas >= 2 ise
    sonra ilk sunucu kapatılır ve yalnızca sahibi o sunucu olan key'ler için GET ölçülür.
    """
    servers = [{"host": HOST, "port": p} for p in free_ports(LEVEL4_SERVERS)]
    keys = [f"k{i:03d}" for i in range(KEY_POOL)]
    result = {"set": [], "get": [], "get_owner_down": []}
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "servers_level4.json")
        write_level4_config(path, servers, replicas)
        running = start_cluster(servers, replication=False, quiet=True, cluster_file=path)
        try:
            with ShardedClient(servers, replicas=replicas, timeout=10) as c:
                for i in range(args.warmup + args.n):             # ısınma SET'leri ölçülmez (bkz. measure)
                    dt = timed(c, f"SET {keys[i % KEY_POOL]} {value}", RESP_OK)
                    if i >= args.warmup:
                        result["set"].append(dt)
                for i in range(args.warmup + args.n):
                    dt = timed(c, f"GET {keys[i % KEY_POOL]}", f"VALUE {value}")
                    if i >= args.warmup:
                        result["get"].append(dt)

                if replicas >= 2:
                    victim_server, victim_proc = running[0]
                    victim = node_id(victim_server["host"], victim_server["port"])
                    owners = make_owners("ring", [node_id(s["host"], s["port"]) for s in servers], replicas)
                    victim_keys = [k for k in keys if owners(k)[0] == victim]
                    stop_cluster([(victim_server, victim_proc)])
                    for i in range(args.down_n):
                        result["get_owner_down"].append(timed(c, f"GET {victim_keys[i % len(victim_keys)]}",
                                                              f"VALUE {value}"))
                    # Doğru kopyanın cevap verdiğini doğrula: failover gerçekten yedeğe gitti mi?
                    if c.last_server() == victim:
                        raise RuntimeError("sahip kapalı ama cevabı o vermiş görünüyor")
        finally:
            stop_cluster(running)
    return result


def run_level4(args, value):
    rows = []
    for replicas in (1, 2):
        for rep in range(1, args.repeat + 1):
            times = measure_level4_cluster(replicas, args, value)
            for op, values in times.items():
                if values:
                    rows.append({"replicas": replicas, "op": op, "repeat": rep, **summarize(values)})
            print(f"  replicas {replicas}, tekrar {rep}: SET medyan {statistics.median(times['set']):.3f} ms, "
                  f"GET medyan {statistics.median(times['get']):.3f} ms", file=sys.stderr)

    labels = {"set": "SET", "get": "GET", "get_owner_down": "GET, sahip kapalı (failover)"}
    print("\n| replicas | İşlem | Ortalama (ms) | Medyan (ms) | p95 (ms) | Min (ms) | Max (ms) |")
    print("|---|---|---|---|---|---|---|")
    for replicas in (1, 2):
        for op in ("set", "get", "get_owner_down"):
            group = [r for r in rows if r["replicas"] == replicas and r["op"] == op]
            if not group:
                continue
            agg = {k: statistics.median(r[k] for r in group) for k in ("mean", "median", "p95", "min", "max")}
            print(f"| {replicas} | {labels[op]} | {agg['mean']:.3f} | {agg['median']:.3f} | {agg['p95']:.3f} | "
                  f"{agg['min']:.3f} | {agg['max']:.3f} |")
    print(f"\nSET (replicas 2) senkron REPL içerir; GET her zaman tek kopyadan okur (R = 1).")
    print(f"'Sahip kapalı' satırı {args.down_n} ölçümdür; Windows'ta reddedilen bağlantı ~2 sn sürer.")

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["replicas", "op", "repeat", "mean", "median", "p95", "min", "max"])
            w.writeheader()
            w.writerows(rows)
        print(f"\nCSV: {args.csv}")


def main():
    parser = argparse.ArgumentParser(description="SET gecikmesini 1, 2 ve 3 kopyayla ölçer")
    parser.add_argument("--n", type=int, default=1000, help="düzen başına ölçülen SET sayısı (varsayılan 1000)")
    parser.add_argument("--warmup", type=int, default=50, help="ölçülmeyen ısınma SET'leri (varsayılan 50)")
    parser.add_argument("--value-size", type=int, default=100, help="value uzunluğu, karakter (varsayılan 100)")
    parser.add_argument("--repeat", type=int, default=1, help="her düzen kaç kez ölçülsün (yeni kümeyle)")
    parser.add_argument("--csv", default=None, help="ham özetleri bu CSV dosyasına da yaz")
    parser.add_argument("--level", type=int, choices=(2, 4), default=2,
                        help="2: primary-backup, 1/2/3 kopya (varsayılan); 4: sharding, replicas 1 ve 2 + failover")
    parser.add_argument("--down-n", type=int, default=20,
                        help="Level 4: sahip kapalıyken ölçülen GET sayısı (varsayılan 20; Windows'ta her biri ~2 sn)")
    args = parser.parse_args()
    if KEY_POOL > MAX_KEYS:
        raise SystemExit("KEY_POOL 256'yı aşmamalı")
    if args.n < 1 or args.warmup < 0 or args.repeat < 1 or args.down_n < 1:
        parser.error("--n, --repeat ve --down-n en az 1, --warmup en az 0 olmalı")
    value = "x" * args.value_size

    print(f"Sistem: {platform.system()} {platform.release()}, Python {platform.python_version()}, "
          f"{platform.machine()}")
    if args.level == 4:
        print(f"Level 4: {LEVEL4_SERVERS} sunucu, işlem başına {args.n} ölçüm (+{args.warmup} ısınma), "
              f"value {args.value_size} karakter, {args.repeat} tekrar\n")
        run_level4(args, value)
        return
    print(f"Düzen başına {args.n} SET (+{args.warmup} ısınma), value {args.value_size} karakter, "
          f"{args.repeat} tekrar\n")

    rows = []
    for copies in (1, 2, 3):
        for rep in range(1, args.repeat + 1):
            servers, replication = build_servers(copies)
            running = start_cluster(servers, replication=replication, quiet=True)
            try:
                times = measure(servers[0]["port"], args.n, args.warmup, value)
            finally:
                stop_cluster(running)
            stats = summarize(times)
            rows.append({"copies": copies, "repeat": rep, **stats})
            print(f"  {copies} kopya, tekrar {rep}: ortalama {stats['mean']:.3f} ms, "
                  f"medyan {stats['median']:.3f} ms", file=sys.stderr)

    # Tekrarlar varsa düzen başına medyanların medyanı alınır (tek bir yavaş çalıştırma sonucu bozmasın)
    print("\n| Kopya | Ortalama (ms) | Medyan (ms) | p95 (ms) | Min (ms) | Max (ms) | Medyan / 1 kopya |")
    print("|---|---|---|---|---|---|---|")
    base = None
    for copies in (1, 2, 3):
        group = [r for r in rows if r["copies"] == copies]
        agg = {k: statistics.median(r[k] for r in group) for k in ("mean", "median", "p95", "min", "max")}
        if base is None:
            base = agg["median"]
        print(f"| {copies} | {agg['mean']:.3f} | {agg['median']:.3f} | {agg['p95']:.3f} | "
              f"{agg['min']:.3f} | {agg['max']:.3f} | {agg['median'] / base:.2f}× |")

    if args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["copies", "repeat", "mean", "median", "p95", "min", "max"])
            w.writeheader()
            w.writerows(rows)
        print(f"\nCSV: {args.csv}")


if __name__ == "__main__":
    main()
