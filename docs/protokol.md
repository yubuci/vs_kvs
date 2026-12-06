# Protokol: Dağıtık Key-Value-Store (INF511, WS 2026)

> Bu belge client ile sunucu arasındaki ve sunucuların kendi arasındaki tüm mesajları tanımlar.
> Paralel çalışmanın tek şartı bu belgedir: client'ı yazan ile sunucuyu yazan kişi birbirini beklemeden, yalnızca buna bakarak çalışabilmelidir.
> Değişiklikler yalnızca Pull Request ile ve üç kişinin onayıyla yapılır. Her değişiklik en alttaki **Değişiklik geçmişi** bölümüne yazılır.

**Sürüm:** 1.4 (04.12.2026)

---

## 1. Genel kurallar

| Konu | Kural |
|---|---|
| Taşıma | TCP |
| Kodlama | **UTF-8**. Kodlama her iki tarafta da açıkça belirtilir (Windows'un varsayılan kodlaması cp1254'tür). |
| Çerçeveleme (framing) | Her mesaj tek bir satırdır ve `\n` ile biter. Okuyan taraf satır sonundaki `\r`'yi atar (telnet ve Windows `\r\n` gönderir). |
| Bağlantı | Aynı bağlantı üzerinden art arda birden fazla komut gönderilebilir. Her komuta **tam olarak bir** cevap satırı gelir. Tek istisna `SYNC` (bkz. 5.2). |
| Büyük/küçük harf | Komut adlarında büyük/küçük harf fark etmez (`set` = `SET`). Key ve value'da fark eder. |
| Ayrıştırma | Satır, tek boşluk karakterine göre **en fazla 3 parçaya** bölünür: `komut`, `key`, `value`. Üçüncü parçadan sonraki her şey (boşluklar dahil) value'ya aittir. Python'da: `line.split(" ", 2)`. |
| Maksimum satır uzunluğu | 4.200 karakter (SET + key + value + boşluklar ≈ 4.101, üstüne pay). Daha uzun bir satır gelirse sunucu `ERR VALUE` döner ve **bağlantıyı kapatır**. |
| Boşluk temizleme | Yalnızca satır sonu karakterleri atılır (`rstrip("\r\n")`). Value'nun başındaki ve sonundaki boşluklar **korunur**. |

### Satır ayrıştırma örnekleri

| Gelen satır | komut | key | value |
|---|---|---|---|
| `SET k1 merhaba dünya\n` | `SET` | `k1` | `merhaba dünya` |
| `set k1 merhaba\r\n` | `SET` | `k1` | `merhaba` |
| `SET k1  iki boşluk\n` | `SET` | `k1` | ` iki boşluk` (başında bir boşluk var) |
| `GET k1\n` | `GET` | `k1` | — |
| `STATS\n` | `STATS` | — | — |

---

## 2. Key ve value kuralları

| Alan | Kural | İhlal edilirse |
|---|---|---|
| Key | 1–16 karakter. Boşluk, tab, `\r` ya da `\n` içeremez. | `ERR KEY` |
| Value | 1–4.080 karakter. Boşluk içerebilir. `\n` içeremez (zaten satırı bitirir). | `ERR VALUE` |
| Kapasite | Bir sunucuda en fazla **256** farklı key bulunur. Var olan bir key'in güncellenmesi sınıra takılmaz. | `ERR FULL` |

> **Uygulama notu:** Bu sınırlar ve doğrulama fonksiyonları yalnızca `common/protocol.py` içinde tanımlanır. Sunucu, client ve testler aynı fonksiyonları kullanır. Hoca "bayt" ya da "tam 16 karakter" derse yalnızca orası değişir.

Sabitler:

```
MAX_KEYS      = 256
MAX_KEY_LEN   = 16
MAX_VALUE_LEN = 4080
MAX_LINE_LEN  = 4200
ENCODING      = "utf-8"
```

---

## 3. Client komutları (Seviye 1)

| İstek | Başarılı cevap | Olası hatalar | Açıklama |
|---|---|---|---|
| `SET <key> <value>` | `OK` | `ERR KEY`, `ERR VALUE`, `ERR FULL` | Yeni key ekler ya da var olanı günceller. |
| `GET <key>` | `VALUE <value>` | `NOT_FOUND`, `ERR KEY` | `NOT_FOUND` bir hata değil, normal bir cevaptır. |
| `STATS` | `STATS <kayıt sayısı>` | — | Test betikleri ve demo için. |
| bilinmeyen komut / boş satır | — | `ERR UNKNOWN` | Bağlantı açık kalır. |

### Eksik ve fazla argümanlar

| İstek | Cevap | Neden |
|---|---|---|
| `GET` | `ERR KEY` | Key yok. |
| `GET k1 fazla` | `ERR KEY` | Key boşluk içeremez. |
| `SET` | `ERR KEY` | Key yok. |
| `SET k1` | `ERR VALUE` | Value yok. |
| `STATS fazla` | `ERR UNKNOWN` | STATS argüman almaz. |

### Kontrol sırası (sunucu)

1. Satır uzunluğu → `ERR VALUE` + bağlantıyı kapat
2. Komut adı → `ERR UNKNOWN`
3. Key → `ERR KEY`
4. Value (yalnızca SET) → `ERR VALUE`
5. Kapasite (yalnızca SET ve yeni bir key ise) → `ERR FULL`

### Örnek oturum

```
> SET sehir1 Istanbul
OK
> SET sehir2 Bursa ve çevresi
OK
> GET sehir2
VALUE Bursa ve çevresi
> GET yok
NOT_FOUND
> SET bu_key_17_karakte x
ERR KEY
> STATS
STATS 2
> HELLO
ERR UNKNOWN
```

### Client komut satırı

```
# Tek komut modu: komutu çalıştırır, cevabı yazar, çıkar
python -m client.client --host 127.0.0.1 --port 5000 SET k1 merhaba dünya
python -m client.client --port 5000 GET k1

# Shell modu: komut verilmezse
python -m client.client --port 5000
kvs> SET k1 merhaba
OK
kvs> exit
```

- Bağlantı ve okuma için timeout 3 saniyedir.
- Sunucuya ulaşılamazsa client traceback değil, anlaşılır bir hata mesajı yazar ve 0'dan farklı bir çıkış koduyla biter.

### Küme modu (Seviye 2)

```
python -m client.client --servers servers.json SET k1 merhaba
python -m client.client --servers servers.json GET k1
```

- `--servers` ve `--port` birlikte kullanılamaz; ikisinden tam biri gerekir. `--port` ile Level 1 davranışı aynen sürer.
- `SET` primary'ye gider. `GET`, `STATS` ve diğer komutlar listedeki ilk **ulaşılabilir** sunucuya gider (liste sırasıyla denenir).
- Cevap `ERR NOT_PRIMARY <port>` ise client, cevabı veren sunucuyla aynı host'taki o porta bağlanıp komutu **bir kez** tekrarlar. İkinci cevap yine `ERR NOT_PRIMARY` ise olduğu gibi döndürülür (döngü yok).
- Primary'ye ulaşılamazsa `SET` başarısız olur (çıkış kodu 2); yeni primary seçilmez (Level 5). `GET` backup'tan okunmaya devam eder.
- `servers.json` hatalıysa (dosya yok, bozuk JSON, primary yok ya da iki tane...) client traceback değil, anlaşılır bir hata yazar ve 2 ile çıkar.
- Zaman aşımında (sunucu bağlıyken cevap vermezse) yeniden deneme yapılmaz; kopan bağlantıda bir kez yeniden bağlanılır.

---

## 4. Hata kodları (tam liste)

| Kod | Ne zaman | Seviye |
|---|---|---|
| `ERR KEY` | Key eksik, boş, 16 karakterden uzun ya da boşluk içeriyor | 1 |
| `ERR VALUE` | Value eksik, 4.080 karakterden uzun ya da satır çok uzun | 1 |
| `ERR FULL` | Sunucuda 256 key var ve gelen key yeni | 1 |
| `ERR UNKNOWN` | Bilinmeyen komut, boş satır ya da beklenmeyen sunucu hatası | 1 |
| `ERR NOT_PRIMARY <port>` | Backup'a client'tan `SET` geldi; `<port>` primary'nin portu | 2 |
| `ERR WRONG_NODE <port>` | Sunucu key'in sahiplerinden biri değil; `<port>` key'in ilk sahibinin portu | 3 |
| `ERR SYNCING` | Sunucu yeniden başladı ve diğer sunuculardan veri çekiyor; client diğer kopyaya gider | 4 |
| `ERR STALE <sayı>` | Sunucular arası: eski term'li `LEAD` ya da eski view_id'li `VIEW`; sayı cevabı verenin güncel değeri | 5 |

---

## 5. Sunucu → sunucu mesajları (Seviye 2+)

> Seviye 1'de uygulanmaz. Şimdiden tanımlandı ki Store ve sunucu buna göre tasarlansın.

### 5.1 Sıra numarası (seq)

- Primary (Seviye 4'te koordinatör) her başarılı `SET`'e artan bir tam sayı (`seq`) verir.
- Her sunucu her key için son uyguladığı `seq`'i saklar.
- Bir kopya, `REPL` ya da `SYNC` ile gelen bir değeri **yalnızca** `seq` o key için saklananından büyükse uygular. Değilse değeri yok sayar, cevap yine `OK` olur.
- Neden: `SYNC` ile gelen eski anlık görüntü, arada gelen daha yeni bir `REPL`'in üzerine yazmasın.

### 5.2 Mesajlar

| Mesaj | Cevap | Açıklama | Seviye |
|---|---|---|---|
| `REPL <seq> <key> <value>` | `OK` / `ERR FULL` | Primary'den backup'a kopyalama. Bu mesajda satır 4 parçaya bölünür: `split(" ", 3)`. | 2 |
| `SYNC <port>` | `ENTRY <seq> <key> <value>` satırları, ardından `END` | Yeniden başlayan backup tüm depoyu çeker. `<port>`: isteği gönderen backup'ın dinlediği port; primary bu backup'ı yeniden "canlı" sayar (sürüm 1.1: sürüm 1.0'da `SYNC` argümansızdı). | 2 |
| `PING <port>`, `VOTE`, `LEAD`, `VIEW`, `LEADER` | | Level 5: ayrıntılar en alttaki **Sürüm 1.4** bölümünde (taslaktaki `GRANT`/`DENY` yerine `VOTE_OK`/`VOTE_NO`) | 5 |

### 5.2.1 Sayı alanları, kontrol sırası ve satır uzunluğu (sürüm 1.1)

| Alan | Kural | İhlal edilirse |
|---|---|---|
| `seq` | Yalnızca ASCII rakamlar, değer ≥ 1. İşaret (`+7`, `-1`), boşluk, alt çizgi (`1_000`), ondalık (`7.0`) ve ASCII olmayan rakamlar (`٧`) geçersizdir. Baştaki sıfırlar kabul edilir (`007` = 7). | `ERR UNKNOWN` |
| `port` | `seq` ile aynı kural; ek olarak değer ≤ 65535. | `ERR UNKNOWN` |

> Neden bu kadar katı? Python'da `int("+7")`, `int("1_000")` ve `int("٧")` sorunsuz çalışır; `"٧".isdigit()` de `True` döner. Ağdan gelen bir mesajın tek bir geçerli yazılışı olmalı.

**`REPL` kontrol sırası:** komut → `seq` → `key` → `value`. Eksik alanlar:

| İstek | Cevap |
|---|---|
| `REPL` | `ERR UNKNOWN` (seq yok) |
| `REPL 7` | `ERR KEY` |
| `REPL 7 k1` | `ERR VALUE` |

**`SYNC`:** tam olarak `SYNC <port>`. Argümansız `SYNC`, fazla argüman ve sondaki boşluk `ERR UNKNOWN` döner (sürüm 1.0'dan kasıtlı kırılma).

**`ENTRY` satırı:** `split(" ", 3)` ile ayrıştırılır; `key` ve `value` yine doğrulanır (bozuk bir primary backup'ın deposuna geçersiz kayıt yazamasın). `END` ve bozuk satır `parse_entry` için aynı sonucu (`None`) verir; bu yüzden alıcı önce `END` kontrolünü yapar.

**Satır uzunluğu:** en uzun `REPL` satırı = 5 (`REPL `) + 19 (seq ≤ 2⁶³−1) + 1 + 16 + 1 + 4080 = **4122**; `ENTRY` satırı **4123**. İkisi de 4200 sınırının altındadır (test: `TestLineLength`).

**Cevap `ERR NOT_PRIMARY <port>`:** backup'a gelen client `SET`'ine verilir; `<port>` primary'nin portudur (1–65535).

### 5.3 Replikasyon kuralı (Seviye 2)

1. Primary `SET`'i doğrular, kilit altında uygular ve `seq` atar.
2. Primary kilidi **bırakır**, sonra ulaşılabilen tüm backup'lara `REPL` gönderir.
3. Ulaşılamayan bir backup atlanır ve "geride" olarak işaretlenir. Ona artık `REPL` gönderilmez.
4. Client'a `OK`, primary ve ulaşılabilen tüm backup'lar yazdıktan sonra döner.
5. Geride kalan ya da yeniden başlayan backup, tekrar `REPL` almadan önce `SYNC` yapmak zorundadır.

> Bu bilinçli bir tercih: tutarlılık yerine erişilebilirlik (CAP). Gerekçesi raporda, bölüm 2.3 ve 2.5'te anlatılır.

### 5.4 Yazma kuralı (Seviye 4, N=2)

Ayrıntılar en alttaki **Sürüm 1.3** bölümünde. Kısaca: key'in iki sahibinden (ring'de saat yönündeki
ilk iki farklı sunucu) **herhangi biri** yazmayı kabul eder, diğer sahibe senkron `REPL` gönderir ve
ancak ondan sonra `OK` döner. Diğer sahip yeni bir key için `ERR FULL` derse yazma geri alınır ve
client `ERR FULL` alır; diğer sahip kapalıysa key şimdilik tek kopyadır.

> 26.11 tarihli eski taslak (rezervasyon + `ERR UNAVAILABLE`) uygulanmadı; 14.11 planındaki
> Level 4 kararlarıyla değiştirildi (sürüm 1.3).

---

## 6. Açık sorular (hocaya sorulacak)

| # | Soru | Şu anki varsayım | Cevap |
|---|---|---|---|
| 1 | Key tam 16 karakter mi, en fazla 16 mı? | 1–16 karakter, boşluksuz | _bekleniyor_ |
| 2 | 4.080 sınırı karakter mi, bayt mı? (16 + 4.080 = 4.096 = 4 KiB bayt sınırı düşündürüyor; UTF-8'de Türkçe karakterler 2 bayt.) | Karakter | _bekleniyor_ |
| 3 | Ödev 3 kişilik grupla yapılabilir mi? | Evet | _bekleniyor_ |

---

## 7. Değişiklik geçmişi

| Tarih | Sürüm | Değişiklik | Kim |
|---|---|---|---|
| 13.11.2026 | 1.0 | İlk sürüm | |
| 18.11.2026 | 1.1 | `SYNC <port>` (argümansız `SYNC` artık geçersiz); `REPL`/`ENTRY`/`END` ayrıştırma kuralları; `seq` ve `port` yalnızca ASCII rakam, ≥ 1, `port` ≤ 65535; `REPL` kontrol sırası (komut, seq, key, value); satır uzunluğu hesabı (4122/4123); `ERR NOT_PRIMARY <port>` biçimi; client `--servers` yönlendirme kuralları | Öğrenci2 |
| 26.11.2026 | 1.2 | `ERR WRONG_NODE <port>`; sharding kuralları (her key yalnızca sahibinde, yerleştirme `common/ring.py` içindeki `make_placement`, düğüm kimliği `host:port`); sunucu `--cluster` / `--placement` / `--vnodes` | Öğrenci2 |
| 01.12.2026 | 1.3 | `ERR SYNCING`; her key iki sahipte (`make_owners`, `replicas`), iki sahip de yazma kabul eder; `seq` artık Lamport saati (`saat × 16 + sunucu sırası`); WRONG_NODE/REPL/SYNC'te sahiplik "sahiplerden biri" demek; yapılandırmada `replicas` alanı ve en fazla 16 sunucu; client failover kuralları; taslaktaki `ERR UNAVAILABLE` kaldırıldı (hiç uygulanmadı) | Öğrenci2 |
| 04.12.2026 | 1.4 | Level 5: `PING <port>` / `PONG`; `VOTE <term> <port>` / `VOTE_OK`/`VOTE_NO <term>` (taslaktaki `GRANT`/`DENY` yerine); `LEAD <term> <port>` / `OK <term>` / `ERR STALE <term>`; `VIEW <view_id> <port,...>` / `OK` / `ERR STALE <view_id>`; `LEADER` / `LEADER <term> <port>` / `LEADER NONE <term>`; yapılandırmada `self_healing` | Öğrenci2 |


## Sürüm 1.2 (Level 3): sharding

Level 3'te key'ler sunucular arasında bölünür: her key yalnızca **bir** sunucuda (sahibinde) durur.
Sahibi `common/ring.py` içindeki `make_placement(...)` belirler. Client, sunucu ve ölçüm betikleri
yerleştirmeyi yalnızca bununla yapar. Düğüm kimliği her yerde `host:port` biçiminde yazılır
(`127.0.0.1:5000`; `localhost` ile `127.0.0.1` iki farklı düğümdür).

### Yeni cevap

| Cevap | Ne zaman | Seviye |
|---|---|---|
| `ERR WRONG_NODE <port>` | Sunucuya, kendisine ait olmayan bir key için SET ya da GET geldi. `<port>`, key'in sahibi olan sunucunun portudur (cevabı veren sunucuyla aynı host). | 3 |

Örnek:
```
client -> 127.0.0.1:5000:  GET k1
5000   -> client:          ERR WRONG_NODE 5001
client -> 127.0.0.1:5001:  GET k1
5001   -> client:          VALUE merhaba
```

### Kurallar

1. **Hangi komutlar kontrol edilir:** yalnızca `SET` ve `GET`. `STATS` kontrolsüzdür: her sunucu
   kendi kayıt sayısını döndürür.
2. **Kontrol sırası (sunucu):** önce komutun kendisi doğrulanır (`ERR KEY`, `ERR VALUE`,
   `ERR UNKNOWN`), sonra sahiplik. Yani geçersiz bir key'e her sunucu aynı `ERR KEY` cevabını verir.
3. **Cevabın biçimi:** `ERR WRONG_NODE`, tek boşluk, port (yalnızca ASCII rakamlar, 1–65535).
   Başka her şey (port yok, harf, 0, 65536, fazladan metin) WRONG_NODE sayılmaz.
   `ERR NOT_PRIMARY <port>` (Level 2) ile **karıştırılmaz**.
4. **Client kuralı:** WRONG_NODE alan client komutu o porta **bir kez** tekrarlar. İkinci cevap da
   WRONG_NODE ise client hata verir (sonsuz yönlendirme yok): sunucular ve client farklı
   yapılandırma, yani farklı ring kullanıyor demektir.
5. **Failover yok:** key'in sahibi kapalıysa komut başarısız olur; başka bir sunucuya yazılmaz.
   Bu, Level 3'ün bilinen sınırıdır (Level 4'ün gerekçesi).
6. **Client'ın STATS'ı:** `ShardedClient` `STATS` komutunu her sunucuya sorar ve `STATS <toplam>`
   döndürür. Bir sunucuya ulaşılamazsa toplam verilmez (eksik bir toplam, veri kaybı gibi görünürdü);
   bunun yerine hata verir. Sunucu başına sayılar için `stats_per_server()` kullanılır.
   Bu, protokolün değil client'ın bir özelliğidir: sunucuya giden satır hâlâ yalnızca `STATS`'tır.
7. **Anahtarsız satırlar:** key'i olmayan ya da SET/GET/STATS olmayan bir satır (ör. `SET`, `FOO x`)
   yönlendirilemez; client listedeki ilk sunucuya yollar, `ERR ...` cevabını sunucu verir.
   Client key ya da value doğrulaması yapmaz: son söz sunucunundur.

### Yapılandırma dosyası: `servers_level3.json`

```json
{
  "placement": "ring",
  "vnodes": 50,
  "servers": [
    {"host": "127.0.0.1", "port": 5000},
    {"host": "127.0.0.1", "port": 5001},
    {"host": "127.0.0.1", "port": 5002}
  ]
}
```

- `placement`: `"ring"` (consistent hashing) ya da `"modn"` (hash mod N, karşılaştırma için). Yoksa `"ring"`.
- `vnodes`: ring'de sunucu başına sanal nokta sayısı, tam sayı ≥ 1. Yoksa 50. `modn` bunu kullanmaz.
- `servers`: boş olmayan liste; `host` boş olmayan metin, `port` 1–65535 arası tam sayı, aynı adres iki kez yazılamaz.
- **`role` alanı yasaktır.** Varsa dosya Level 2'nindir (`servers.json`) ve reddedilir.
- Aynı dosya **her sunucuda ve client'ta** kullanılmalıdır. Farklı dosyalar farklı ring demektir.
  Sunucunun WRONG_NODE kontrolü bunu fark eder ama düzeltemez.

### Komut satırı

```
python -m server.server --port 5000 --cluster servers_level3.json [--placement ring|modn] [--vnodes 50]
python -m client.client --cluster servers_level3.json SET k1 merhaba
python -m client.client --cluster servers_level3.json            # shell: STATS toplamı + sunucu başına sayılar
python -m client.client --cluster servers_level3.json --placement modn GET k1
```

`--cluster`, `--port` ve `--servers` ile birlikte kullanılamaz. `--placement` yalnızca `--cluster` ile
kullanılır ve dosyadaki değeri geçersiz kılar.

## Sürüm 1.3 (Level 4): sharding + replikasyon (N = 2)

Level 3'te her key yalnızca bir sunucudaydı; o sunucu kapanınca key'lerinin yaklaşık üçte biri
okunamıyordu. Level 4'te her key ring'de saat yönündeki **ilk iki farklı sunucuda** durur
(`common/ring.py` içindeki `make_owners(mode, nodes, 2, vnodes)`). Birincisi **sahip**, ikincisi
**yedek**tir. Bir sunucu kapanınca her key'in en az bir kopyası ayakta kalır.

### Yeni cevap

| Cevap | Ne zaman | Seviye |
|---|---|---|
| `ERR SYNCING` | Sunucu yeniden başladı ve diğer sunuculardan veri çekiyor (`SYNC`). Client'ın `SET` ve `GET` isteklerine bu cevabı verir; `REPL` ve `STATS` normal işlenir. Argümanı yoktur. | 4 |

Neden gerekli: depo bellektedir, yeniden başlayan sunucu boştur. Toparlanma bitmeden gelen bir
`GET`'e `NOT_FOUND` demek yanlış olurdu (key var, yalnızca henüz gelmedi). `ERR SYNCING` client'a
"bana sorma, diğer kopyaya git" der.

### Değişen anlamlar (biçimler aynı)

| Mesaj | Level 4'teki anlamı |
|---|---|
| `ERR WRONG_NODE <port>` | Sunucu key'in sahiplerinden **biri değilse** döner. `<port>` key'in ilk sahibinin portudur. |
| `REPL <seq> <key> <value>` | Gönderen, key'in **diğer** sahibidir. Alan sunucu key'in sahiplerinden biri değilse `ERR WRONG_NODE`. |
| `SYNC <port>` | **Her** sunucu cevap verir ve yalnızca isteyen sunucunun sahibi olduğu key'leri gönderir. |
| `STATS` | Değişmedi: her sunucu kendi kayıt sayısını döndürür, **kopyalar dahil**. |

### Kurallar

1. **Kim yazma kabul eder:** key'in iki sahibinden herhangi biri. Kabul eden sunucu diğer sahibe
   senkron `REPL` gönderir; client'a `OK` ancak ondan sonra döner.
2. **Kapasite:** yeni bir key için diğer sahip `ERR FULL` dönerse yazma geri alınır ve client
   `ERR FULL` alır. Böylece kabul edilen her key iki kopyadadır. Diğer sahip kapalıysa (`down`)
   key şimdilik tek kopyadır; diğer sahip geri gelince `SYNC` ile tamamlanır.
3. **Hangi yazma daha yeni (`seq`):** iki sunucu da yazma kabul edebildiği için `seq` artık bir
   **Lamport saati**dir: `seq = saat × 16 + sunucu_sırası` (sunucu sırası: dosyadaki sırası, 0..15).
   Gelen her `REPL`/`ENTRY` yerel saati `max(saat, seq // 16)` yapar. İki sunucu hiçbir zaman aynı
   `seq`'i üretmez; büyük `seq` kazanır.
4. **Yeniden başlayan sunucu:** önce bağlantı kabul etmeye başlar (durum `SYNCING`), sonra diğer
   **bütün** sunuculardan `SYNC` çeker, sonra hazır olur.
5. **Sınır:** `replicas = 1` ise her şey Level 3 gibidir (bit bit aynı). En fazla 16 sunucu
   (`seq` biçimi yüzünden).

### Client kuralları (`ShardedClient`, `replicas` ≥ 2)

1. `SET` ve `GET`, key'in sahipleri **sırayla** denenir: önce sahip, sonra yedek.
2. Sıradaki kopyaya geçme sebepleri: bağlanılamadı, bağlantı koptu, zaman aşımı, ya da `ERR SYNCING`.
3. Başka **her** cevap (`OK`, `VALUE`, `NOT_FOUND`, `ERR FULL`, `ERR KEY` ...) olduğu gibi döndürülür;
   diğer kopyaya sorulmaz. Bunlar sunucunun o key için gerçek cevabıdır.
4. `ERR WRONG_NODE` → aynı host, o port, **bir kez** (Level 3 kuralı). İkinci WRONG_NODE bir
   yapılandırma hatasıdır (`KVRoutingError`): failover bunu gizlemez, diğer kopya denenmez.
5. Hiçbir kopya cevap vermezse `KVError`; mesajda denenen bütün adresler ve sebepleri yazar.
6. Failover kararı her komut için yeniden verilir: sahip geri gelince bir sonraki komut yine ona gider.
7. Okuma tek kopyadan yapılır (R = 1): yedek geride kaldıysa eski değer okunabilir. Bilinçli bir
   tercih (CAP: erişilebilirlik); raporda bilinen sınırlar arasında.

Örnek (sahip 5000 kapalı):
```
client -> 127.0.0.1:5000:  GET k1          (bağlantı reddedildi)
client -> 127.0.0.1:5001:  GET k1
5001   -> client:          VALUE merhaba
```

Örnek (sahip 5000 yeni açıldı, toparlanıyor):
```
client -> 127.0.0.1:5000:  GET k1
5000   -> client:          ERR SYNCING
client -> 127.0.0.1:5001:  GET k1
5001   -> client:          VALUE merhaba
```

### Yapılandırma dosyası: `servers_level4.json`

```json
{
  "placement": "ring",
  "vnodes": 50,
  "replicas": 2,
  "servers": [
    {"host": "127.0.0.1", "port": 5000},
    {"host": "127.0.0.1", "port": 5001},
    {"host": "127.0.0.1", "port": 5002}
  ]
}
```

- `replicas`: key başına kopya sayısı, tam sayı, 1 ile sunucu sayısı arasında (`true`/`false` geçersiz).
  Yoksa 1, yani `servers_level3.json` değişmeden Level 3 dosyası olarak kalır.
- En fazla 16 sunucu (her sharding dosyası için).
- Diğer alanlar sürüm 1.2'deki gibi. Client'ta `--replicas` seçeneği **yoktur**: kopya sayısı yalnızca
  dosyadan okunur, çünkü client ve sunucuların paylaştığı tek şey dosyadır.

### Komut satırı

```
python -m server.server --port 5000 --cluster servers_level4.json [--replicas 2]
python -m client.client --cluster servers_level4.json SET k1 merhaba
python -m client.client --cluster servers_level4.json            # shell; STATS: toplam (kopyalar dahil) + sunucu başına
```

Sunucudaki `--replicas`, dosyadakini geçersiz kılar (yalnızca ölçüm betikleri için).


## Sürüm 1.4 (Level 5): heartbeat, leader seçimi, view

Level 5'te sunucular birbirinin arızasını kendileri fark eder (heartbeat), kendi aralarında bir leader
seçer (Raft'ın yalnızca seçim kısmı) ve leader kümede kimin olduğunu (**view**) duyurur. Bu bölümdeki
mesajların hepsi **sunucular arasıdır**; client yalnızca `LEADER`'ı kullanır (demo, test, ölçüm).
Tasarım kararları için bkz. `level5_gorevler.md`, bölüm 3.1.

### Mesajlar

| İstek | Cevap | Ne zaman |
|---|---|---|
| `PING <port>` | `PONG` | Heartbeat, 500 ms'de bir. `<port>`: gönderenin dinlediği port. |
| `VOTE <term> <port>` | `VOTE_OK <term>` / `VOTE_NO <term>` | Aday `<port>`, `<term>` için oy istiyor. Cevaptaki term, cevabı verenin **güncel** term'i. |
| `LEAD <term> <port>` | `OK <term>` / `ERR STALE <term>` | Leader heartbeat'i. Küçük term → `ERR STALE` (eski leader bunu görünce follower'a döner). |
| `VIEW <view_id> <port,port,...>` | `OK` / `ERR STALE <view_id>` | Leader'ın üyelik kararı. Eski `view_id` → `ERR STALE` ve cevabı verenin güncel view_id'si. |
| `LEADER` | `LEADER <term> <port>` / `LEADER NONE <term>` | Bu sunucuya göre şu an leader kim. Seçimden önce `LEADER NONE 0`. |

Örnek (5001 term 3'te aday, 5000'den oy istiyor, sonra leader olarak heartbeat gönderiyor):
```
5001 -> 5000:  VOTE 3 5001
5000 -> 5001:  VOTE_OK 3
5001 -> 5000:  LEAD 3 5001
5000 -> 5001:  OK 3
5001 -> 5000:  VIEW 3001 5000,5001
5000 -> 5001:  OK
client -> 5000: LEADER
5000 -> client: LEADER 3 5001
```

### Ayrıştırma kuralları

1. Bu mesajlarda value yok: satır `split(" ")` ile bölünür ve parça sayısı **tam** olmalı.
   Fazla ya da eksik argüman, çift boşluk ve sondaki boşluk geçersizdir (`SYNC` ile aynı katılık).
2. `term`, `view_id` ve port, `seq` ile aynı kuralla okunur (bölüm 5.2.1): yalnızca ASCII rakamlar,
   değer ≥ 1, port ≤ 65535. **term 0 ve view_id 0 gönderilmez**: başlangıç term'i ve başlangıç
   view'ı 0'dır, ama bir aday term'ini artırarak (≥ 1), leader ise yeni bir view_id ile gönderir.
3. Kontrol sırası: komut → sayı (term / view_id) → port / üye listesi. Her hata `ERR UNKNOWN`
   (bunlar client komutu değil; yanlış biçim bir programlama hatasıdır).
4. Üye listesi: en az bir port, virgülle ayrılır, virgülün yanında boşluk yok, boş eleman yok,
   aynı port iki kez yok. Sıra korunur (anlamını alan taraf belirler).
5. Komut adlarında büyük/küçük harf fark etmez (`ping` = `PING`). `LEAD` ve `LEADER` ayrı komutlardır.
6. `ERR STALE` **her zaman bir sayıyla** gönderilir. Bu bir yönlendirme değildir: `parse_wrong_node` /
   `parse_not_primary` onu tanımaz.
7. Cevap okuma (`parse_vote_reply`, `parse_lead_reply`, `parse_leader`, `parse_stale`): tam eşleşme
   değilse `None`. Bir aday için `None` **oy yok** demektir; bozuk bir cevap asla oy sayılmaz.
8. `LEADER` cevabındaki term 0 olabilir (hiç seçim olmadan sorulursa); bu yüzden orada 0 geçerlidir.

### Sunucuların uyguladığı ek kurallar (06.12, Öğrenci1 ve Öğrenci3'ün uygulamasından)

- **Sıra:** `PING`, `VOTE`, `LEAD`, `VIEW`, `LEADER` sahiplik kontrolünden ÖNCE işlenir (key'leri yok)
  ve `ERR SYNCING` durumundan etkilenmez: toparlanan bir sunucu da seçime ve heartbeat'e katılır.
- **`VIEW` cevapları:** eski `view_id` → `ERR STALE <güncel id>`; aynı `view_id` ve aynı üyeler → `OK`
  (leader iki kez gönderdi, değişiklik yok); aynı `view_id` ama farklı üyeler → `ERR STALE <güncel id>`
  (tek leader ile olmamalı); yapılandırma dosyasında olmayan bir port → `ERR UNKNOWN`.
  Üyeler sunucuda sıralanır (sıra anlamsız), yani `5002,5000` ile `5000,5002` aynı view'dır.
- **`view_id`:** leader `max(term × 1000, eski id) + 1` kullanır; böylece id yalnızca artar ve yeni bir
  term'in view'ı eski term'inkinden her zaman büyüktür. Başlangıç view'ı (0, bütün sunucular) duyurulmaz.
- **`LEADER` client'ta:** sharding client'ı (`--cluster`) bunu her sunucuya sorar ve en büyük term'i
  bilen sunucunun gördüğünü özetler (README, Level 5). Tek bir sunucuya (`--port`) sorulursa cevap aynen döner.

### Bir Level 4 sunucusu

`self_healing` kapalı bir sunucu bu mesajların hiçbirini işlemez, hepsine `ERR UNKNOWN` der
(Level 1–4'teki gibi bilinmeyen komut). Yani 1.4 mesajları eski bir kümeye gönderilirse zarar vermez.

### Yapılandırma dosyası: `servers_level5.json`

`servers_level4.json` ile aynı, tek fark `"self_healing": true`:

```json
{
  "placement": "ring",
  "vnodes": 50,
  "replicas": 2,
  "self_healing": true,
  "servers": [
    {"host": "127.0.0.1", "port": 5000},
    {"host": "127.0.0.1", "port": 5001},
    {"host": "127.0.0.1", "port": 5002}
  ]
}
```

- `self_healing`: `true` ya da `false` (JSON bool; `1` ya da `"true"` geçersiz). Yoksa `false`, yani
  Level 3 ve 4 dosyaları değişmeden eski anlamlarında kalır.
- `self_healing: true` yalnızca `replicas` ≥ 2 ile geçerlidir: tek kopyada onarılacak bir şey yoktur.
