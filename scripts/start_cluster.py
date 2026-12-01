"""
Kümeyi tek komutla başlatır.

İki mod, yapılandırma dosyasından anlaşılır:
  - Level 2 (replikasyon): dosyadaki sunucuların "role" alanı var -> 1 primary + N backup
  - Level 3 (sharding):    "role" alanı yok -> her sunucu "--cluster <dosya>" ile başlar,
                           key'ler sunuculara bölünür (bkz. docs/level3_gorevler.md, 3.6)
  - Level 4 (sharding + replikasyon): aynı dosya biçimi, "replicas": 2 ile
                           (bkz. docs/level4_gorevler.md, 3.8). Sunucu replicas'ı dosyadan okur;
                           --replicas verilirse dosyadakini geçersiz kılar.

Çalıştırma (depo kökünden):
    python -m scripts.start_cluster                       # servers.json ya da varsayılan küme
    python -m scripts.start_cluster --config servers.json
    python -m scripts.start_cluster --replication off     # herkes rolsüz (Level 1 davranışı)
    python -m scripts.start_cluster --log-dir logs        # her sunucunun çıktısı ayrı dosyaya
    python -m scripts.start_cluster --config servers_level3.json                  # sharding
    python -m scripts.start_cluster --config servers_level3.json --vnodes 10      # dosyadakini geçersiz kıl
    python -m scripts.start_cluster --config servers_level3.json --placement modn
    python -m scripts.start_cluster --config servers_level4.json                  # Level 4
    python -m scripts.start_cluster --config servers_level3.json --replicas 2     # aynısı, dosyayı değiştirmeden

Ctrl+C ile bütün sunucular kapatılır.

Diğer betikler (ör. tests/test_cluster.py) start_cluster() ve stop_cluster()
fonksiyonlarını doğrudan kullanabilir. Level 4 testleri ve ölçümleri için ayrıca:
    stop_server(running, port)       tek sunucuyu durdurur (çökme benzetimi)
    restart_server(running, port)    aynı komut satırıyla yeniden başlatır
    wait_synced(host, port)          sunucu ERR SYNCING demeyi bırakana kadar bekler
"""

import argparse
import json
import os
import subprocess
import sys
import time

from client.client import KVClient, KVError

from common.config import ConfigError, load_servers, load_shard_config

# Depo kökü: betik nereden çağrılırsa çağrılsın sunucular buradan başlatılır
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# servers.json yoksa kullanılan küme (docs/level2_gorevler.md, bölüm 2.2 ile aynı)
DEFAULT_SERVERS = [
    {"host": "127.0.0.1", "port": 5000, "role": "primary"},
    {"host": "127.0.0.1", "port": 5001, "role": "backup"},
    {"host": "127.0.0.1", "port": 5002, "role": "backup"},
]

READY_TIMEOUT = 5.0   # saniye; bir sunucunun bağlantı kabul etmeye başlaması için
SYNC_TIMEOUT = 15.0   # saniye; yeniden başlayan sunucunun diğerlerinden veri çekmesi için

# Protokol 1.3 (docs/level4_gorevler.md, 3.4). TODO(Level 4): Öğrenci2'nin protocol.py'si
# main'e girince common.protocol.ERR_SYNCING'den alınacak; değer aynı.
ERR_SYNCING = "ERR SYNCING"


class ClusterError(Exception):
    """Küme başlatılamadı (port dolu, yapılandırma hatalı, sunucu cevap vermiyor)."""


# ---------------------------------------------------------------------------
# Yapılandırma
# ---------------------------------------------------------------------------

def load_config(path):
    """Level 2 sunucu listesini okur (common.config.load_servers ile doğrulanmış).

    Dosya yoksa varsayılan kümeyi döndürür. Dönüş: (sunucular, dosyadan_mı).
    """
    if not os.path.exists(path):
        return [dict(s) for s in DEFAULT_SERVERS], False
    try:
        return load_servers(path), True
    except ConfigError as e:
        raise ClusterError(str(e)) from e


def check_config(servers, replication):
    """Listenin başlatılabilir olduğunu kontrol eder; sorun varsa ClusterError."""
    if not servers:
        raise ClusterError("sunucu listesi boş")
    ports = [s["port"] for s in servers]
    if len(set(ports)) != len(ports):
        raise ClusterError(f"aynı port birden fazla kez kullanılmış: {ports}")
    if replication:
        primaries = [s for s in servers if s.get("role") == "primary"]
        if len(primaries) != 1:
            raise ClusterError(f"tam olarak 1 primary olmalı, {len(primaries)} bulundu")


def addr(server):
    return f"{server['host']}:{server['port']}"


def is_shard_file(path):
    """Dosya Level 3 (sharding) yapılandırması mı? Sunucularda "role" alanı yoksa evet."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        servers = data["servers"]
    except (OSError, ValueError, KeyError, TypeError):
        return False                                 # okunamıyorsa Level 2 yolu hatayı anlaşılır biçimde verir
    return bool(servers) and all(isinstance(s, dict) and "role" not in s for s in servers)


def load_shard_servers(path):
    """Level 3 dosyasını okur: (sunucular, placement, vnodes). Hatalarda ClusterError."""
    try:
        config = load_shard_config(path)
    except ConfigError as e:
        raise ClusterError(str(e)) from e
    return config["servers"], config["placement"], config["vnodes"]


def write_shard_config(path, servers, placement="ring", vnodes=50, replicas=None):
    """Geçici bir Level 3/4 yapılandırma dosyası yazar (test ve ölçüm betikleri için).

    servers: [{"host", "port"}, ...]. Sunucular bu dosyayı --cluster ile okur.
    replicas: None ise alan yazılmaz (Level 3 dosyası); 2 ise Level 4.
    """
    data = {"placement": placement, "vnodes": vnodes}
    if replicas is not None:
        data["replicas"] = replicas
    data["servers"] = [{"host": s["host"], "port": s["port"]} for s in servers]
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def build_command(server, servers, replication, cluster_file=None, placement=None, vnodes=None,
                  replicas=None):
    """Bir sunucuyu başlatacak komut satırını üretir.

    Level 2: docs/level2_gorevler.md, bölüm 2.1. Level 3/4 (cluster_file verilirse):
    docs/level3_gorevler.md 3.4 ve level4_gorevler.md 3.6; placement / vnodes / replicas
    dosyadakini geçersiz kılar.
    """
    cmd = [sys.executable, "-m", "server.server", "--host", server["host"], "--port", str(server["port"])]
    if cluster_file:
        cmd += ["--cluster", cluster_file]
        if placement:
            cmd += ["--placement", placement]
        if vnodes is not None:
            cmd += ["--vnodes", str(vnodes)]
        if replicas is not None:
            cmd += ["--replicas", str(replicas)]
        return cmd                                   # sharding: rol yok
    if not replication:
        return cmd                                   # rolsüz: Level 1 davranışı

    primary = next(s for s in servers if s.get("role") == "primary")
    if server is primary:
        backups = [addr(s) for s in servers if s is not primary]
        cmd += ["--role", "primary"]
        if backups:
            cmd += ["--peers", ",".join(backups)]
    else:
        cmd += ["--role", "backup", "--primary", addr(primary)]
    return cmd


# ---------------------------------------------------------------------------
# Başlatma ve durdurma
# ---------------------------------------------------------------------------

def port_in_use(host, port):
    """Portta şu an cevap veren bir program var mı?

    Gerekli, çünkü wait_ready() yalnızca "bu portta biri STATS'a cevap veriyor mu"
    diye bakar. Port zaten başka bir sunucudaysa onun cevabını alıp bizimki
    başlamadan "hazır" sanırdı.
    """
    try:
        with KVClient(host, port, timeout=0.5) as c:
            c.connect()
        return True
    except KVError:
        return False


def wait_ready(proc, host, port, timeout=READY_TIMEOUT):
    """Sunucu STATS'a cevap verene kadar bekler. Süreç ölürse ya da süre dolarsa ClusterError."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise ClusterError(f"{host}:{port} hemen kapandı (çıkış kodu {proc.returncode}); port dolu olabilir")
        try:
            with KVClient(host, port, timeout=0.5) as c:
                c.send_command("STATS")
            return
        except KVError:
            time.sleep(0.1)                          # henüz dinlemiyor, biraz sonra tekrar dene
    raise ClusterError(f"{host}:{port} {timeout:g} sn içinde hazır olmadı")


def start_cluster(servers, replication=True, log_dir=None, quiet=False,
                  cluster_file=None, placement=None, vnodes=None, replicas=None):
    """Sunucuları başlatır ve hepsi hazır olunca [(server, proc), ...] döndürür.

    Level 2: önce primary, sonra backup'lar. Bir backup açılırken primary'den SYNC
    çektiği için primary'nin o anda dinliyor olması gerekir.
    Level 3: cluster_file verilirse her sunucu "--cluster cluster_file" ile başlar
    (replication yok sayılır). servers, o dosyadaki sunucularla aynı olmalı.
    Bir sunucu başlamazsa o ana kadar başlatılanlar kapatılır ve ClusterError fırlatılır.
    """
    if cluster_file:
        replication = False
        # Sunucular depo kökünde başlar; göreli yol orada başka bir yeri gösterebilir
        cluster_file = os.path.abspath(cluster_file)
    check_config(servers, replication)
    if replication:
        ordered = sorted(servers, key=lambda s: s.get("role") != "primary")   # primary başa
    else:
        ordered = list(servers)
    if log_dir:
        os.makedirs(log_dir, exist_ok=True)

    running = []
    try:
        for server in ordered:
            if port_in_use(server["host"], server["port"]):
                raise ClusterError(f"{addr(server)} zaten kullanılıyor (başka bir sunucu açık mı?)")
            if log_dir:
                out = open(os.path.join(log_dir, f"{server['port']}.log"), "w", encoding="utf-8")
            elif quiet:
                out = subprocess.DEVNULL
            else:
                out = None                           # sunucu logu bu terminale akar ([port] önekiyle)
            cmd = build_command(server, servers, replication, cluster_file, placement, vnodes, replicas)
            proc = subprocess.Popen(cmd, cwd=REPO_ROOT, stdout=out, stderr=out)
            if log_dir:
                out.close()                          # çocuk süreç kendi kopyasını tutar; bizimki gereksiz
            running.append((server, proc))
            wait_ready(proc, server["host"], server["port"])
    except BaseException:
        stop_cluster(running)                        # yarım kalmış kümeyi geride bırakma
        raise
    return running


def stop_cluster(running, timeout=5.0):
    """Bütün sunucuları kapatır: önce nazikçe (terminate), cevap vermeyeni zorla (kill)."""
    for _server, proc in running:
        if proc.poll() is None:
            proc.terminate()
    for _server, proc in running:
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


# ---------------------------------------------------------------------------
# Level 4: tek sunucuyu durdurma, yeniden başlatma, toparlanmayı bekleme
# ---------------------------------------------------------------------------

def _find(running, port):
    """running içinde portu verilen sunucunun sırası. Yoksa ClusterError."""
    for i, (server, _proc) in enumerate(running):
        if server["port"] == port:
            return i
    raise ClusterError(f"{port} portunda başlatılmış bir sunucu yok")


def stop_server(running, port, timeout=5.0):
    """Tek bir sunucuyu durdurur (çökme benzetimi). running listesi değişmez.

    kill kullanılır, terminate değil: gerçek bir çökmede sunucu kapanış işi yapamaz.
    Depo bellekte olduğu için ikisinin sonucu aynıdır (veri gider); Windows'ta zaten
    ikisi de aynı şeyi yapar. Süreç zaten kapalıysa bir şey yapmaz.
    """
    _server, proc = running[_find(running, port)]
    if proc.poll() is None:
        proc.kill()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise ClusterError(f"{port} {timeout:g} sn içinde kapanmadı")


def restart_server(running, port, log_dir=None, quiet=False):
    """Durdurulmuş bir sunucuyu ilk başlatıldığı komut satırıyla yeniden başlatır.

    running listesinde o sunucunun süreci yenisiyle değiştirilir (stop_cluster yenisini
    de kapatsın diye). Sunucu bağlantı kabul edene kadar bekler; toparlanmanın
    (ERR SYNCING) bitmesini beklemez, onun için wait_synced.

    log_dir verilirse çıktı <port>.log dosyasının SONUNA eklenir: ilk çalışmanın logu
    (çökmeden önceki kısım) kaybolmasın.
    """
    i = _find(running, port)
    server, old = running[i]
    if old.poll() is None:
        raise ClusterError(f"{addr(server)} hâlâ çalışıyor; önce stop_server")
    if port_in_use(server["host"], port):
        raise ClusterError(f"{addr(server)} başka bir program tarafından kullanılıyor")
    if log_dir:
        out = open(os.path.join(log_dir, f"{port}.log"), "a", encoding="utf-8")
    elif quiet:
        out = subprocess.DEVNULL
    else:
        out = None
    # old.args: ilk Popen'a verilen komut satırı; aynı --cluster / --replicas / --vnodes ile açılır
    proc = subprocess.Popen(old.args, cwd=REPO_ROOT, stdout=out, stderr=out)
    if log_dir:
        out.close()                                  # çocuk süreç kendi kopyasını tutar
    running[i] = (server, proc)
    try:
        wait_ready(proc, server["host"], port)
    except BaseException:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        raise
    return proc


def wait_synced(host, port, timeout=SYNC_TIMEOUT, probes=64):
    """Sunucu toparlanmayı bitirene kadar bekler. Bitti ise True, süre dolarsa False.

    Toparlanma sürerken sunucu, SAHİBİ olduğu key'ler için SET/GET'e ERR SYNCING der
    (sahibi olmadığı key'e ise hemen ERR WRONG_NODE). Bu yüzden sahibi olduğu bir key
    bulunana kadar "probe0", "probe1", ... denenir; ring'i bilmek gerekmez.
    N = 2 ve 3 sunucuyla her sunucu key'lerin ~2/3'ünün sahibidir, ilk birkaç deneme yeter.

    Sunucu sahibi olduğu bir key için ERR SYNCING dışında bir şey (NOT_FOUND, VALUE ...)
    döndürünce toparlanma bitmiştir. probes kadar key'in hiçbirinin sahibi değilse
    (çok büyük küme) ya da Level 1–3 sunucusuysa, ERR SYNCING hiç görülmediği için True.
    """
    deadline = time.monotonic() + timeout
    n = 0
    while time.monotonic() < deadline:
        try:
            with KVClient(host, port, timeout=0.5) as c:
                while n < probes:
                    response = c.send_command(f"GET probe{n}")
                    if response == ERR_SYNCING:
                        break                        # sahibi olduğu key, henüz hazır değil
                    if response.startswith("ERR WRONG_NODE"):
                        n += 1                       # bu key'in sahibi değil, sonrakine bak
                        continue
                    return True                      # sahibi ve cevap verdi: toparlanma bitti
                else:
                    return True                      # hiç ERR SYNCING görülmedi
        except KVError:
            pass                                     # henüz dinlemiyor ya da bağlantı koptu
        time.sleep(0.1)
    return False


# ---------------------------------------------------------------------------
# Komut satırı
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Key-Value-Store kümesini başlatır")
    parser.add_argument("--config", default=os.path.join(REPO_ROOT, "servers.json"),
                        help="sunucu listesi (varsayılan: depo kökündeki servers.json; yoksa 5000/5001/5002)")
    parser.add_argument("--replication", choices=["on", "off"], default="on",
                        help="off: bütün sunucular rolsüz başlar (Level 1 davranışı)")
    parser.add_argument("--log-dir", default=None,
                        help="her sunucunun çıktısını bu klasörde <port>.log dosyasına yaz")
    parser.add_argument("--placement", choices=["ring", "modn"], default=None,
                        help="yalnızca Level 3 dosyasıyla: dosyadaki yerleştirmeyi geçersiz kıl")
    parser.add_argument("--vnodes", type=int, default=None,
                        help="yalnızca Level 3 dosyasıyla: dosyadaki sanal düğüm sayısını geçersiz kıl")
    parser.add_argument("--replicas", type=int, default=None,
                        help="yalnızca Level 3/4 dosyasıyla: her key'in kopya sayısı (Level 4: 2)")
    args = parser.parse_args()
    replication = args.replication == "on"
    sharding = os.path.exists(args.config) and is_shard_file(args.config)
    if not sharding and (args.placement or args.vnodes is not None or args.replicas is not None):
        parser.error("--placement / --vnodes / --replicas yalnızca Level 3/4 yapılandırma dosyasıyla "
                     "(role alanı olmayan) kullanılır")
    if args.replicas is not None and args.replicas < 1:
        parser.error("--replicas en az 1 olmalı")
    if args.vnodes is not None and args.vnodes < 1:
        parser.error("--vnodes en az 1 olmalı")

    try:
        if sharding:
            servers, placement, vnodes = load_shard_servers(args.config)
            placement = args.placement or placement
            vnodes = vnodes if args.vnodes is None else args.vnodes
            print(f"Yapılandırma: {args.config} (sharding: {placement}"
                  + (f", {vnodes} sanal düğüm" if placement == "ring" else "")
                  + (f", {args.replicas} kopya" if args.replicas is not None else "") + ")")
            running = start_cluster(servers, log_dir=args.log_dir, cluster_file=args.config,
                                    placement=args.placement, vnodes=args.vnodes,
                                    replicas=args.replicas)
            replication = False
        else:
            servers, from_file = load_config(args.config)
            kaynak = args.config if from_file else "varsayılan küme (servers.json yok)"
            print(f"Yapılandırma: {kaynak}")
            running = start_cluster(servers, replication=replication, log_dir=args.log_dir)
    except ClusterError as e:
        print(f"Hata: {e}", file=sys.stderr)
        raise SystemExit(1)
    except KeyboardInterrupt:
        raise SystemExit(130)

    print("\nKüme hazır:")
    for server, proc in running:
        rol = "shard" if sharding else (server.get("role", "-") if replication else "rolsüz")
        print(f"  {addr(server):<17} {rol:<8} pid {proc.pid}")
    print("Durdurmak için Ctrl+C.\n")

    try:
        while True:
            time.sleep(0.5)
            # Bir sunucu beklenmedik şekilde kapanırsa haber ver (ör. elle kapatıldı ya da çöktü)
            for server, proc in running:
                if proc.poll() is not None and not server.get("_bildirildi"):
                    print(f"Uyarı: {addr(server)} kapandı (çıkış kodu {proc.returncode})", file=sys.stderr)
                    server["_bildirildi"] = True
    except KeyboardInterrupt:
        print("\nKüme kapatılıyor...")
    finally:
        stop_cluster(running)
        print("Bütün sunucular kapatıldı.")


if __name__ == "__main__":
    main()
