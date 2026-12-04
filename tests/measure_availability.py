"""
Erişilebilirlik ölçümü (Level 4): sunucular kapanınca kaç key okunamaz?

Level 3'te her key tek sunucuda (replicas = 1): bir sunucu kapanınca key'lerinin hepsi
okunamaz (~1/3). Level 4'te her key iki sunucuda (replicas = 2): tek bir sunucu kapanınca
okunamayan key 0 olmalı; iki sunucu birden kapanınca, iki sahibi de kapalı olanlar
okunamaz (3 sunucuda ~1/3).

İki kısım:
  - TAHMİN (sunucusuz): make_owners ile her key'in sahipleri hesaplanır. Bir key, bütün
    sahipleri kapalıysa okunamaz. 10.000 key ile oranlar; bütün düzenler (modN, vnode
    1/10/50/200), replicas 1 ve 2, her tek sunucu ve her sunucu çifti kapalı.
  - ÖLÇÜM (gerçek küme): her senaryo için TAZE bir 3 sunuculu küme açılır, 250 key yazılır,
    senaryodaki sunucular durdurulur (stop_server, çökme benzetimi), sonra her key ayakta
    kalan sahiplerinden okunur. Aynı 250 key için tahmin edilen okunamayan key sayısıyla
    TAM OLARAK aynı olmalı.

Okuma, ayakta kalan sahiplere doğrudan yapılır (ShardedClient failover'ı yerine): sonuç
aynıdır, ama Windows kapalı porta bağlanmayı ~2 sn bekletiyor; her key için önce kapalı
sahibe gitmek ölçümü dakikalarca uzatırdı. Client'ın failover'ı test_replicated_cluster'da
ve Öğrenci2'nin testlerinde sınanıyor.

Portlar sabittir (varsayılan 5000-5002): dağılım portlara bağlıdır (bkz. notlar.md, 2026-11-21).

Çalıştırma (depo kökünden):
    python -m tests.measure_availability --offline     # yalnızca tahmin (saniyeler)
    python -m tests.measure_availability               # tahmin + ölçüm (modN ve vnode 50; ~1 dk)
    python -m tests.measure_availability --vnodes 1 10 50 200 --csv availability.csv
"""

import argparse
import csv
import itertools
import os
import tempfile

from client.client import KVClient
from common.protocol import RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import (
    ClusterError, start_cluster, stop_cluster, stop_server, wait_synced, write_shard_config,
)

HOST = "127.0.0.1"
N_SERVERS = 3
OFFLINE_KEYS = 10_000
LIVE_KEYS = 250          # replicas = 2 ile sunucu başına ~167 kayıt: 256'nın altında, ERR FULL yok
TIMEOUT = 2.0


def nodes_for(base_port):
    return [node_id(HOST, base_port + i) for i in range(N_SERVERS)]


def scenarios(nodes):
    """Kapatılacak sunucu kümeleri: önce her tek sunucu, sonra her çift."""
    return [frozenset(c) for r in (1, 2) for c in itertools.combinations(nodes, r)]


def lost_keys(owners, keys, down):
    """Bütün sahipleri down içinde olan key'ler (okunamaz)."""
    return [k for k in keys if set(owners(k)) <= down]


def configs(vnode_list):
    """(etiket, mode, vnodes) listesi; modN'de vnodes kullanılmaz."""
    return [("modN", "modn", 1)] + [(f"vnode {v}", "ring", v) for v in vnode_list]


# ---------------------------------------------------------------------------
# Tahmin (sunucusuz)
# ---------------------------------------------------------------------------

def predict_table(base_port, vnode_list, replicas_list):
    """Her düzen ve replicas için: 1 ve 2 sunucu kapalıyken okunamayan oran (ortalama, en kötü)."""
    nodes = nodes_for(base_port)
    keys = [f"k{i}" for i in range(OFFLINE_KEYS)]
    rows = []
    for label, mode, vnodes in configs(vnode_list):
        for replicas in replicas_list:
            owners = make_owners(mode, nodes, replicas, vnodes)
            row = {"duzen": label, "replicas": replicas}
            for n_down in (1, 2):
                fractions = [len(lost_keys(owners, keys, down)) / len(keys)
                             for down in scenarios(nodes) if len(down) == n_down]
                row[f"kapali{n_down}_ort"] = sum(fractions) / len(fractions)
                row[f"kapali{n_down}_maks"] = max(fractions)
            rows.append(row)
    return rows


def print_predict_table(rows):
    print(f"\nTahmin ({OFFLINE_KEYS} key): okunamayan key oranı")
    print("| Düzen | replicas | 1 sunucu kapalı (ort. / en kötü) | 2 sunucu kapalı (ort. / en kötü) |")
    print("|---|---|---|---|")
    for r in rows:
        print(f"| {r['duzen']} | {r['replicas']} "
              f"| {pct(r['kapali1_ort'])} / {pct(r['kapali1_maks'])} "
              f"| {pct(r['kapali2_ort'])} / {pct(r['kapali2_maks'])} |")


def pct(x):
    return f"%{x * 100:.1f}".replace(".", ",")        # rapor Almanca: ondalık virgül


# ---------------------------------------------------------------------------
# Ölçüm (gerçek küme)
# ---------------------------------------------------------------------------

def ask(port, line):
    with KVClient(HOST, port, timeout=TIMEOUT) as c:
        return c.send_command(line)


def measure_one(base_port, mode, vnodes, replicas, down, keys, tmp):
    """Taze küme aç, key'leri yaz, down'u durdur, okunamayan key'leri say."""
    nodes = nodes_for(base_port)
    owners = make_owners(mode, nodes, replicas, vnodes)
    port = {n: int(n.rsplit(":", 1)[1]) for n in nodes}
    servers = [{"host": HOST, "port": port[n]} for n in nodes]
    path = os.path.join(tmp, "cluster.json")
    write_shard_config(path, servers, placement=mode, vnodes=vnodes, replicas=replicas)
    running = start_cluster(servers, cluster_file=path, quiet=True)
    try:
        for n in nodes:
            if not wait_synced(HOST, port[n]):
                raise ClusterError(f"{n} açılışta toparlanmayı bitirmedi")
        for k in keys:
            answer = ask(port[owners(k)[0]], f"SET {k} v_{k}")
            if answer != RESP_OK:
                raise ClusterError(f"SET {k}: {answer}")
        for n in down:
            stop_server(running, port[n])
        lost = []
        for k in keys:
            alive = [port[n] for n in owners(k) if n not in down]
            if not any(ask(p, f"GET {k}") == f"VALUE v_{k}" for p in alive):
                lost.append(k)
        return lost
    finally:
        stop_cluster(running)


def measure_table(base_port, vnode_list, replicas_list):
    nodes = nodes_for(base_port)
    keys = [f"k{i}" for i in range(LIVE_KEYS)]
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        for label, mode, vnodes in configs(vnode_list):
            for replicas in replicas_list:
                owners = make_owners(mode, nodes, replicas, vnodes)
                for down in scenarios(nodes):
                    predicted = lost_keys(owners, keys, down)
                    measured = measure_one(base_port, mode, vnodes, replicas, down, keys, tmp)
                    rows.append({
                        "duzen": label, "replicas": replicas,
                        "kapali": "+".join(n.rsplit(":", 1)[1] for n in sorted(down)),
                        "tahmin": len(predicted), "olcum": len(measured),
                        "ayni": predicted == measured,
                    })
                    r = rows[-1]
                    print(f"  {label:<9} replicas={replicas} kapalı={r['kapali']:<10} "
                          f"tahmin {r['tahmin']:>3}  ölçüm {r['olcum']:>3}  {'✓' if r['ayni'] else '✗ FARKLI'}",
                          flush=True)
    return rows


def print_measure_table(rows):
    print(f"\nÖlçüm ({LIVE_KEYS} key, gerçek 3 sunucu): okunamayan key sayısı")
    print("| Düzen | replicas | Kapalı | Tahmin | Ölçüm |")
    print("|---|---|---|---|---|")
    for r in rows:
        print(f"| {r['duzen']} | {r['replicas']} | {r['kapali']} | {r['tahmin']} | {r['olcum']} |")
    same = sum(r["ayni"] for r in rows)
    print(f"\nTahmin = ölçüm (aynı key'ler): {same}/{len(rows)}")


def write_csv(path, predict_rows, measure_rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["tur", "duzen", "replicas", "kapali", "tahmin", "olcum", "oran_ort", "oran_maks"])
        for r in predict_rows:
            for n_down in (1, 2):
                w.writerow(["tahmin", r["duzen"], r["replicas"], f"{n_down} sunucu", "", "",
                            f"{r[f'kapali{n_down}_ort']:.4f}", f"{r[f'kapali{n_down}_maks']:.4f}"])
        for r in measure_rows:
            w.writerow(["olcum", r["duzen"], r["replicas"], r["kapali"], r["tahmin"], r["olcum"], "", ""])


def main():
    parser = argparse.ArgumentParser(description="Level 4 erişilebilirlik ölçümü")
    parser.add_argument("--vnodes", type=int, nargs="+", default=None,
                        help="sanal düğüm sayıları (varsayılan: tahminde 1 10 50 200, ölçümde 50)")
    parser.add_argument("--replicas", type=int, nargs="+", default=[1, 2])
    parser.add_argument("--base-port", type=int, default=5000, help="ilk port (varsayılan 5000)")
    parser.add_argument("--offline", action="store_true", help="yalnızca tahmin; sunucu başlatma")
    parser.add_argument("--csv", default=None)
    args = parser.parse_args()
    if any(r < 1 or r > N_SERVERS for r in args.replicas):
        parser.error(f"--replicas 1 ile {N_SERVERS} arasında olmalı")

    predict_rows = predict_table(args.base_port, args.vnodes or [1, 10, 50, 200], args.replicas)
    print_predict_table(predict_rows)

    measure_rows = []
    if not args.offline:
        print(f"\nÖlçüm: her senaryo için taze küme, portlar {args.base_port}-{args.base_port + N_SERVERS - 1}")
        try:
            measure_rows = measure_table(args.base_port, args.vnodes or [50], args.replicas)
        except ClusterError as e:
            print(f"Hata: {e}")
            raise SystemExit(1)
        print_measure_table(measure_rows)

    if args.csv:
        write_csv(args.csv, predict_rows, measure_rows)
        print(f"\nCSV: {args.csv}")


if __name__ == "__main__":
    main()
