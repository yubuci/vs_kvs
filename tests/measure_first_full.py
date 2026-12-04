"""
"İlk ERR FULL" ölçümü (Level 3 ve 4): 3 sunucu teoride 3 × 256 = 768 kayıt tutar, pratikte kaç?

Key'ler sunuculara eşit dağılmadığı için bir sunucu diğerlerinden önce 256'ya ulaşır;
o sunucuya düşen bir sonraki YENİ key, diğer sunucularda yer olsa bile ERR FULL alır.
Bu betik iki şeyi ölçer:
  - ilk ERR FULL kaçıncı key'de geliyor
  - ilk 600 key yazılınca kaçı ERR FULL alıyor (600 key demosu sığar mı?)

Level 4 (--replicas 2): her key iki sunucuda saklanır, teorik üst sınır 3 × 256 / 2 = 384.
Bir key'in İKİ sahibinden biri doluysa key ERR FULL alır (sunucu yazmayı geri alır, bkz.
level4_gorevler.md 3.1); kabul edilen her key iki sahibine de yazılır. Demo büyüklüğü de
değişir: Level 3 demosu 600 key, Level 4 demosu 250 key (600 sığmaz).

Her düzen ve her key kümesi için iki sayı yan yana konur:
  - TAHMİN: yerleştirme deterministik olduğu için ring.py ile önceden hesaplanır (sunucusuz)
  - ÖLÇÜM:  gerçek 3 sunucuya (ayrı süreçler, --cluster) key'ler tek tek yazılır
İkisi TAM OLARAK aynı olmalı. Farklıysa sunucunun 256 sınırında ya da yerleştirmede hata var.

Ölçümde ShardedClient kullanılmaz: key'in (ilk) sahibi make_owners ile hesaplanıp doğrudan o
sunucuya KVClient ile gidilir (aynı kural; sunucu yanlış sunucuyu WRONG_NODE ile reddeder).

Portlar sabittir: sanal noktalar sunucu adının ("127.0.0.1:5000#i") hash'iyle yerleştiği için
dağılım portlara bağlıdır (bkz. notlar.md, 2026-11-21). --port-sets ile farklı port kümeleri denenir.

Çalıştırma (depo kökünden):
    python -m tests.measure_first_full                 # tahmin + ölçüm (birkaç dakika)
    python -m tests.measure_first_full --offline       # yalnızca tahmin (saniyeler)
    python -m tests.measure_first_full --key-sets 10 --port-sets 3 --csv first_full.csv
    python -m tests.measure_first_full --replicas 1 2 --csv first_full.csv   # Level 3 ve 4 yan yana
"""

import argparse
import csv
import os
import statistics
import tempfile

from client.client import KVClient
from common.protocol import ERR_FULL, MAX_KEYS, RESP_OK
from common.ring import make_owners, node_id
from scripts.start_cluster import ClusterError, start_cluster, stop_cluster, wait_synced, write_shard_config

HOST = "127.0.0.1"
N_SERVERS = 3
DEMO_KEYS = 600                      # Level 3 demosu
DEMO_KEYS_BY_REPLICAS = {1: 600, 2: 250}   # Level 4 demosu 250 key (scripts/demo_level4.py)
# Güvercin yuvası: 3 × 256 + 1 = 769. key'de bir sunucunun dolmuş olması kesin
MAX_ATTEMPTS = N_SERVERS * MAX_KEYS + 1


def key_stream(key_set):
    """Bir key kümesinin key'leri; her küme farklı key'ler (en uzunu 9 karakter)."""
    return [f"s{key_set:02d}_{i:04d}" for i in range(MAX_ATTEMPTS)]


def nodes_for(base_port):
    return [node_id(HOST, base_port + i) for i in range(N_SERVERS)]


def predict(place, keys):
    """Level 3 (tek kopya) tahmini. Dönüş: (ilk ERR FULL'un sırası (1'den), ilk 600'de ERR FULL
    sayısı, 600'deki dağılım). plot_figures.py bunu kullanır; imza değişmedi."""
    return predict_owners(lambda key: [place(key)], keys, DEMO_KEYS)


def predict_owners(owners, keys, demo):
    """Sunucusuz tahmin, n kopya: owners(key) -> [sahip, yedek, ...].

    Sahiplerden BİRİ doluysa key ERR FULL alır ve hiçbir yere yazılmaz (sunucu geri alır);
    değilse bütün sahiplerinde bir yer kaplar. Dönüş: (ilk ERR FULL'un sırası (1'den),
    ilk demo key'de ERR FULL sayısı, demo anındaki sunucu başına kayıt sayısı).
    """
    counts = {}
    first_full = None
    full_in_demo = 0
    at_demo = None
    for i, key in enumerate(keys, start=1):
        holders = owners(key)
        if any(counts.get(h, 0) >= MAX_KEYS for h in holders):   # bir sahip dolu: ERR FULL
            if first_full is None:
                first_full = i
            if i <= demo:
                full_in_demo += 1
        else:
            for h in holders:
                counts[h] = counts.get(h, 0) + 1
        if i == demo:
            at_demo = dict(counts)
        if first_full is not None and i >= demo:
            break
    return first_full, full_in_demo, at_demo


def measure(place, keys, base_port, mode, vnodes, replicas=1, demo=DEMO_KEYS):
    """Gerçek kümede ölçüm; dönüş predict_owners() ile aynı biçimde.

    place(key): key'in İLK sahibi; SET oraya gider. replicas >= 2 ise sunucu diğer sahibe
    REPL gönderir ve diğer sahip doluysa yazmayı geri alıp ERR FULL döner.
    """
    servers = [{"host": HOST, "port": base_port + i} for i in range(N_SERVERS)]
    with tempfile.TemporaryDirectory() as tmp:
        cfg = os.path.join(tmp, "cluster.json")
        write_shard_config(cfg, servers, placement=mode, vnodes=vnodes,
                           replicas=replicas if replicas > 1 else None)
        running = start_cluster(servers, quiet=True, cluster_file=cfg)
        clients = {}
        try:
            for s in servers:
                # Level 4: açılışta toparlanma (ERR SYNCING) bitmeden yazılırsa ölçüm bozulur
                if not wait_synced(HOST, s["port"]):
                    raise ClusterError(f"{s['port']} açılışta toparlanmayı bitirmedi")
                clients[node_id(HOST, s["port"])] = KVClient(HOST, s["port"], timeout=10)
            first_full = None
            full_in_demo = 0
            for i, key in enumerate(keys, start=1):
                response = clients[place(key)].send_command(f"SET {key} v")
                if response == ERR_FULL:
                    if first_full is None:
                        first_full = i
                    if i <= demo:
                        full_in_demo += 1
                elif response != RESP_OK:
                    raise RuntimeError(f"{key}: beklenmeyen cevap {response!r}")
                if first_full is not None and i >= demo:
                    break
            # Sunuculardan gerçek kayıt sayıları (yalnızca bilgi için)
            stats = {n: c.send_command("STATS") for n, c in clients.items()}
        finally:
            for c in clients.values():
                c.close()
            stop_cluster(running)
    return first_full, full_in_demo, stats


def configs(vnode_list):
    return [("mod N", "modn", 1)] + [(f"ring, vnode {v}", "ring", v) for v in vnode_list]


def main():
    parser = argparse.ArgumentParser(description="İlk ERR FULL ölçümü: tahmin ve gerçek küme")
    parser.add_argument("--vnodes", type=int, nargs="+", default=[1, 10, 50, 200])
    parser.add_argument("--key-sets", type=int, default=5, help="kaç farklı key kümesi (varsayılan 5)")
    parser.add_argument("--base-port", type=int, default=5000, help="ilk port (varsayılan 5000)")
    parser.add_argument("--port-sets", type=int, default=1, help="kaç port kümesi (base, +100, ...)")
    parser.add_argument("--offline", action="store_true", help="yalnızca tahmin; sunucu başlatma")
    parser.add_argument("--replicas", type=int, nargs="+", default=[1],
                        help="kopya sayıları (1 = Level 3, 2 = Level 4; ör. --replicas 1 2)")
    parser.add_argument("--csv", default=None)
    args = parser.parse_args()
    if any(r not in DEMO_KEYS_BY_REPLICAS for r in args.replicas):
        parser.error(f"--replicas yalnızca {sorted(DEMO_KEYS_BY_REPLICAS)} olabilir")

    bases = [args.base_port + 100 * i for i in range(args.port_sets)]
    rows = []
    mismatches = 0
    for replicas in args.replicas:
        demo = DEMO_KEYS_BY_REPLICAS[replicas]
        for label, mode, v in configs(args.vnodes):
            for base in bases:
                owners = make_owners(mode, nodes_for(base), replicas, v)
                place = lambda key, owners=owners: owners(key)[0]      # SET ilk sahibe gider
                for ks in range(args.key_sets):
                    keys = key_stream(ks)
                    p_first, p_demo, p_dist = predict_owners(owners, keys, demo)
                    row = {"replicas": replicas, "label": label, "mode": mode,
                           "vnodes": v if mode == "ring" else "", "base_port": base, "key_set": ks,
                           "demo_keys": demo, "pred_first_full": p_first, "pred_full_in_demo": p_demo,
                           "dist_at_demo": " / ".join(str(p_dist.get(n, 0)) for n in nodes_for(base))}
                    if not args.offline:
                        try:
                            m_first, m_demo, _stats = measure(place, keys, base, mode, v, replicas, demo)
                        except ClusterError as e:
                            raise SystemExit(f"Hata: küme başlatılamadı: {e}")
                        row.update(meas_first_full=m_first, meas_full_in_demo=m_demo,
                                   match=(m_first, m_demo) == (p_first, p_demo))
                        if not row["match"]:
                            mismatches += 1
                            print(f"  UYUŞMAZLIK: replicas {replicas}, {label}, port {base}, küme {ks}: "
                                  f"tahmin {p_first}/{p_demo}, ölçüm {m_first}/{m_demo}")
                    rows.append(row)
                print(f"  replicas {replicas}, {label}, port {base}: bitti", flush=True)

    src = "tahmin" if args.offline else "ölçüm (tahminle karşılaştırmalı)"
    key_first = "pred_first_full" if args.offline else "meas_first_full"
    key_demo = "pred_full_in_demo" if args.offline else "meas_full_in_demo"
    for replicas in args.replicas:
        demo = DEMO_KEYS_BY_REPLICAS[replicas]
        limit = N_SERVERS * MAX_KEYS // replicas
        print(f"\n### İlk ERR FULL, {N_SERVERS} sunucu, replicas {replicas} ({src}; {args.key_sets} key kümesi"
              + (f", {len(bases)} port kümesi" if len(bases) > 1 else f", portlar {bases[0]}...") + ")\n")
        head = (f"| Düzen | İlk ERR FULL (medyan) | En küçük – en büyük | {demo} key'de ERR FULL (medyan) "
                f"| {demo} key sığdı |")
        sep = "|---|---|---|---|---|"
        if not args.offline:
            head += " Tahmin = ölçüm |"
            sep += "---|"
        print(head)
        print(sep)
        for label, _mode, _v in configs(args.vnodes):
            g = [r for r in rows if r["label"] == label and r["replicas"] == replicas]
            firsts = [r[key_first] for r in g]
            demos = [r[key_demo] for r in g]
            fits = sum(1 for d in demos if d == 0)
            line = (f"| {label} | {statistics.median(firsts):.0f} | {min(firsts)} – {max(firsts)} | "
                    f"{statistics.median(demos):.0f} | {fits}/{len(g)} |")
            if not args.offline:
                line += f" {sum(r['match'] for r in g)}/{len(g)} |"
            print(line)
        print(f"\nTeorik üst sınır: {N_SERVERS} × {MAX_KEYS} / {replicas} = {limit} key.")
    if not args.offline:
        print("Tahmin ve ölçüm her çalıştırmada aynı." if mismatches == 0
              else f"DİKKAT: {mismatches} çalıştırmada tahmin ile ölçüm farklı.")

    if args.csv:
        fields = list(rows[0].keys())
        with open(args.csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows(rows)
        print(f"CSV: {args.csv}")
    if mismatches:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
