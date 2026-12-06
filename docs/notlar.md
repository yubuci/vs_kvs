# Proje günlüğü: kararlar ve sorunlar

> Her kararı ve her hatayı tarihiyle buraya yazın. Raporun "Probleme" ve "Entwurf" bölümleri buradan çıkacak.

## 2026-11-13

- **Karar:** Protokol satır tabanlı; her mesaj `\n` ile biter. Satır en fazla 3 parçaya bölünür (`split(" ", 2)`), çünkü value boşluk içerebilir.
- **Karar:** Sınırlar ve doğrulama yalnızca `common/protocol.py` içinde. Hoca "bayt" ya da "tam 16 karakter" derse tek dosya değişir.
- **Karar:** `parse_line` istisna fırlatmaz, her zaman bir `Request` döndürür. Sunucu kodunda `try/except` gerekmez.
- **Karar:** Satır sonunda yalnızca `\r\n` atılır (`rstrip("\r\n")`, `strip()` değil). Value'nun başındaki ve sonundaki boşluklar kullanıcının verisidir.
- **Hata (belgede):** `protokol.md`'deki örnek oturumda `bu_key_17_karakt` için `ERR KEY` bekleniyordu, ama key 16 karakterdi, yani geçerliydi. Birim testi yakaladı. Ders: örnekleri de test et.

## 2026-11-14

- **Karar:** `Store` ağdan habersiz (yalnızca dict + `threading.Lock`). Ağ olmadan test edilebiliyor.
- **Karar:** "Key var mı → yer var mı → yaz" tek bir kilit bloğunda. Ayrı olsaydı iki thread aynı anda "255 kayıt var" görüp ikisi de ekleyebilirdi (257 kayıt).
- **Karar:** Doluyken var olan key güncellenebilir; sınır yalnızca yeni key için geçerli.
- **Hata:** `Store.__init__` içinde `self._max_keys` tanımlanmamıştı; `set` çağrılınca `AttributeError`. 300 thread'lik testte her thread aynı hatayı bastığı için çıktı 1000 satırı geçti. Ders: uzun hata çıktısında önce tekrar eden son satıra bak.
- **Gözlem:** Git, Linux'ta oluşturulan dosyalar için "LF will be replaced by CRLF" uyarısı verdi. Zararsız; gerekirse `.gitattributes` ile sabitlenir.
- **Karar:** Sunucuda bağlantı başına bir thread. Soket `makefile()` + `readline()` ile okunuyor: TCP mesaj değil bayt akışı taşır, tek `recv()` yarım satır ya da birden fazla satır döndürebilir.
- **Karar:** Dinleyen sokette `settimeout(1.0)`. Windows'ta bloklayan `accept()` Ctrl+C'yi yakalamıyor; timeout ile döngü saniyede bir uyanıyor.
- **Karar:** `SO_REUSEADDR` ve `listen(512)`; yeniden başlatmada "Address already in use" olmasın ve 300 eşzamanlı bağlantı kuyruğa sığsın.
- **Karar:** Client doğrulama yapmıyor, satırı olduğu gibi gönderiyor; kurallar tek yerde (sunucuda). Bedeli: hatalı komut için de bir ağ gidiş-dönüşü.
- **Karar:** Client kopan bağlantıda bir kez yeniden bağlanıp komutu tekrarlıyor. SET ve GET tekrarlanınca aynı sonucu verdiği için güvenli.
- **Gözlem:** Sunucu kapalıyken client: `WinError 10061` (bağlantı reddedildi), traceback yok, anlaşılır mesaj.
- **Gözlem:** Sunucu yeniden başlatılınca `STATS 0`: veri yalnızca RAM'de. Level 2'nin (replikasyon) gerekçesi.
- **Gözlem:** 5000 ve 5001 portlarındaki iki sunucu birbirinin verisini görmüyor. Level 2 ve 3'ün gerekçesi.
- **Ölçüm:** `tests/load_test.py`, Windows, 20 tekrar: Test A (300 client, yeni key) her seferinde 256 OK / 44 ERR FULL; Test B (50 client, aynı key) her seferinde tek tutarlı kayıt. 40/40 geçti.

## Açık konular

- Hocaya sorulacak: key tam 16 mı en fazla 16 mı; 4.080 karakter mi bayt mı; 3 kişilik grup olur mu.
- `protokol.md` ekipçe gözden geçirilecek.



## 2026-11-16 (Öğrenci1, Level 2 Aşama A)

- **Karar:** Store her key için (value, seq) saklıyor. seq sayacı kilit altında artıyor; "kontrol, numara ver, yaz" tek kilit bloğunda.
- **Karar:** Başarısız SET (ERR KEY, ERR VALUE, ERR FULL) seq harcamıyor.
- **Karar:** apply_replicated yalnızca gelen seq saklanandan büyükse yazıyor (>=: aynı mesaj iki kez gelebilir).
- **Karar:** apply_replicated deponun kendi sayacını değiştirmiyor; backup numara üretmez. Level 5'te bir backup primary olursa sayacın yükseltilmesi gerekecek.
- **Hata:** execute(), set()'in döndürdüğü çifti ayırmadan "hata var mı" diye sınıyordu; içi dolu bir çift her zaman doğru sayıldığı için her SET hatalı görünürdü.
- **Ders:** Etkileşimli Python oturumu dosyanın eski hâlini bellekte tutar; değişiklikten sonra yeniden başlatmak gerekir.


## 2026-11-16 (Öğrenci1, Level 2 Aşama B)

- **Karar:** Replicator her backup için ayrı bir KVClient ve ayrı bir kilit tutuyor. Ortak tek kilit olsaydı yavaş bir backup diğerine gönderimi de bekletirdi.
- **Karar:** Ulaşılamayan (1 sn timeout) ya da REPL'e OK dışında cevap veren backup "behind" oluyor ve mark_alive çağrılana kadar atlanıyor. Atlanmasaydı her SET ölü backup için 1 sn beklerdi.
- **Karar:** replicate() istisna fırlatmıyor; bir backup sorunu client'ın SET'ini bozmamalı.
- **Karar:** Primary, store.set döndükten (depo kilidi bırakıldıktan) sonra replicate çağırıyor; ağ işlemi kilit altında yapılmıyor. Bedeli: aynı key'e iki SET backup'a ters sırayla varabilir, apply_replicated'deki seq karşılaştırması bunu çözüyor.
- **Karar:** Senkron replikasyon: client'a OK, ulaşılabilen backup'lar cevap verdikten sonra dönüyor.
- **Gözlem:** İki backup kapalıyken ilk SET yaklaşık 2 sn sürdü (backup başına 1 sn), sonraki SET'ler anında döndü.
- **Hata:** Testlerde ResourceWarning (unclosed socket): Replicator bağlantıları kapatmıyordu. Replicator.close() eklendi.
- **Açık:** Backup rolü (ERR NOT_PRIMARY, REPL uygulama) protocol.py 1.1'i, SYNC çağrıları sync.py'yi bekliyor.


## 2026-11-17 (Öğrenci1, Level 2 Aşama C: race_demo)

- **Deney:** `python -m tests.race_demo --runs 500` (Windows, Python 3.11.9). 300 thread aynı anda 300 yeni key ekliyor, sınır 256, her varyant 500 tekrar.

| Varyant | 256'yı aşan çalıştırma | Oran | En az | En çok |
|---|---|---|---|---|
| Store (kilitli) | 0/500 | %0 | 256 | 256 |
| UnsafeStore (kilitsiz) | 0/500 | %0 | 256 | 256 |
| UnsafeStore (kilitsiz, pencere genişletilmiş) | 476/500 | %95,2 | 256 | 286 |

- **Gözlem:** Kilitsiz depo, pencere genişletilmeden 500 denemede hiç hata vermedi. Hata kodda var ama görünmüyor: Python thread'leri seyrek değiştirdiği için kontrol ile yazma arasına başka bir thread nadiren giriyor.
- **Gözlem:** Kontrol ile yazma arasına `time.sleep(0)` konunca (pencere bilerek genişletildi) 500 çalıştırmanın 476'sında sınır aşıldı, en fazla 286 kayıt oluştu (30 fazla). Kalan 24 çalıştırmada yarış yine oluşmadı.
- **Ders:** Yarış hatası testte görünmeyebilir; "500 kez denedim, çalıştı" kanıt değildir. Doğruluğu kilit garanti eder.

## 2026-11-18 (Öğrenci2, Level 2 Aşama A ve B: protokol, config, client)

- **Karar:** `seq` ve `port` için tek bir katı ayrıştırıcı (`_parse_positive_int`): yalnızca ASCII rakam, değer ≥ 1, port ≤ 65535. İşaret, boşluk, alt çizgi ve ASCII olmayan rakam reddedilir. Baştaki sıfır bilinçli olarak kabul edilir (`007` = 7).
- **Ders:** `int()` ağdan gelen veri için fazla hoşgörülü: `int("+7")`, `int(" 7 ")`, `int("1_000")` ve `int("٧")` çalışır. `"٧".isdigit()` de `True` döner; doğru kontrol `isascii()` ve `isdigit()` birlikte. Protokol sınırında bir mesajın tek bir geçerli yazılışı olmalı.
- **Karar:** `REPL` kontrol sırası komut → seq → key → value. Eksik seq `ERR UNKNOWN`, eksik key `ERR KEY`, eksik value `ERR VALUE` (SET ile aynı mantık).
- **Karar:** Argümansız `SYNC` artık `ERR UNKNOWN` (sürüm 1.0'dan kasıtlı kırılma; `SYNC <port>` şart). Sondaki boşluklu `SYNC 5001 ` da reddedilir.
- **Karar:** `parse_line` REPL için `validate_key` ve `validate_value` kullanıyor. Ağdan gelen veri depoya girmeden doğrulanır (`apply_replicated` kendisi doğrulamaz).
- **Gözlem:** `parse_entry` `END` ve bozuk satır için aynı `None` değerini döndürüyor; ikisini ayırt edemiyor. Çağıran (`pull_sync`) önce `line == RESP_END` kontrolünü yapmalı. Docstring'e ve protokol.md'ye yazıldı.
- **Hesap:** En uzun REPL satırı 5 + 19 + 1 + 16 + 1 + 4080 = 4122, ENTRY 4123; ikisi de `MAX_LINE_LEN` = 4200'ün altında (19 hane: seq ≤ 2^63−1 varsayımı). `TestLineLength` bunu test ediyor.
- **Karar:** `config.py`'de tüm doğrulama `load_servers` içinde (tek yer); `primary_of` ve `backups_of` basit kalıyor. Hatalar tek bir `ConfigError` ile bildirilir, client traceback yerine mesaj yazar.
- **Hata (yakalanan tuzak):** Python'da `bool`, `int`'in alt sınıfı; `"port": true` `isinstance(port, int)` kontrolünden geçerdi. Açıkça dışlandı ve test edildi.
- **Karar:** Yönlendirme kararı client'ta (`ClusterClient`). SET ise primary'ye, değilse ilk ulaşılabilir sunucuya. Sadece ilk kelimeye bakılır; key/value kuralları client'ta tekrarlanmaz.
- **Karar:** `ERR NOT_PRIMARY <port>` yalnızca BİR kez izlenir. İki sunucu birbirini gösterirse (yanlış yapılandırma) sonsuz döngü olmaz; ikinci NOT_PRIMARY olduğu gibi döndürülür.
- **Karar:** Primary'ye ulaşılamazsa SET hata verir, GET backup'tan gelir. Failover yok: yeni primary seçilmez (Level 5'in gerekçesi).
- **Hata/Düzeltme:** `KVClient.send_command` zaman aşımında da bir kez yeniden deniyordu. Takılı kalmış bir backup için `Replicator`'da bekleme 1 sn yerine 2 sn oluyordu. Çözüm: zaman aşımı için `KVTimeout` (KVError'un alt sınıfı); zaman aşımında yeniden deneme yok, kopan bağlantıda hâlâ bir kez deneniyor.
- **Yöntem:** Her test yazıldıktan sonra kodu bilerek bozup testin kırmızıya döndüğünü doğruladık (mutasyon denemesi): `isascii()` kaldırma, REPL'de kontrol sırasını değiştirme, port aralığını kaldırma, yönlendirmeyi döngüye çevirme, zaman aşımında yeniden denemeyi geri koyma, `bool` portu kabul etme, SET'i ilk sunucuya yollama. Hepsi en az bir testi kırdı.
- **Açık:** Failover demosu (primary'yi kapat → GET çalışıyor, SET ne dönüyor) gerçek üç sunucuyla yapılıp sonucu buraya yazılacak. Client tarafı testle doğrulandı (`test_primary_down_set_fails_but_get_works_from_backup`); gerçek küme Öğrenci1 (backup rolü) ve Öğrenci3 (sync) birleşince denenebilir.

## 2026-11-19 (Öğrenci3, Level 2 Aşama A ve B: start_cluster, sync)

- **Karar:** `scripts/start_cluster.py` önce primary'yi, sonra backup'ları başlatır. Backup açılırken primary'den SYNC çektiği için primary'nin o sırada dinliyor olması gerekir.
- **Karar:** `start_cluster()` ve `stop_cluster()` ayrı fonksiyonlar; Aşama C'deki `test_cluster.py` kümeyi bunlarla kuracak. `servers.json` yoksa betik varsayılan kümeyle (5000/5001/5002) çalışır.
- **Hata:** İlk sürüm, port başka bir sunucu tarafından tutulurken "küme hazır" dedi. Hazır olma kontrolü "bu porta bağlanıp STATS sor" idi ve portu tutan yabancı sunucu cevap verdi; bizim sunucu ise hemen kapanmıştı. Çözüm: başlatmadan önce portun boş olduğu kontrol ediliyor (`port_in_use`).
- **Ders:** "Bir şey cevap veriyor" ile "benim başlattığım şey cevap veriyor" aynı değil. Hazır olma kontrolü yanlış süreci de onaylayabilir.
- **Karar:** `serve_sync` önce `mark_alive`, sonra `snapshot` çağırır. Ters sırada, ikisinin arasındaki SET'ler ne görüntüde olurdu ne de REPL ile giderdi. Bu sırayla bazı kayıtlar iki kez gelebilir; `apply_replicated` aynı seq'i ikinci kez uygulamadığı için zararsız. Sıra `test_sira_once_mark_alive_sonra_snapshot` ile test ediliyor.
- **Karar:** `mark_alive` tanımadığı bir backup'ı sessizce yok sayıyor (ör. `--peers`'te `localhost`, bağlantı `127.0.0.1`'den). O backup hiç REPL almaz ve fark edilmeden geride kalır. `serve_sync` bu durumda uyarı logluyor.
- **Karar:** `pull_sync` hiçbir durumda istisna fırlatmaz (primary kapalı, cevap yok, `ERR ...`, bağlantı yarıda koptu, bozuk satır). Uyarı loglar ve uygulanan kayıt sayısını döndürür; backup açılmaya devam eder.
- **Karar:** Kayıtlar geldikçe uygulanır. Bağlantı yarıda koparsa uygulanmış kayıtlar kalır; her biri primary'deki gerçek bir yazma olduğu için güvenli, bir sonraki SYNC eksikleri tamamlar.
- **Karar:** `parse_entry` `END` ve bozuk satır için aynı `None`'u döndürdüğünden (Öğrenci2'nin notu) `pull_sync` önce `line == RESP_END` kontrol ediyor; sonra gelen `None` "bozuk satır" sayılıp atlanıyor.
- **Hata (platform farkı):** `test_primary_kapali` Linux'ta geçti, Windows'ta başarısız oldu (2,03 sn, sınır 2,0 sn). Linux kimsenin dinlemediği bir porta bağlantıyı anında reddediyor; Windows birkaç kez yeniden deneyip "reddedildi" hatasını ancak ~2 sn sonra veriyor. Test "hemen döner" yerine "timeout'u aşmadan, istisnasız 0 döner" kontrol edecek şekilde düzeltildi (`pull_sync(..., timeout=1.0)`).
- **Ders:** Zamana bağlı testleri tek bir işletim sisteminde çalıştırmak platforma özgü varsayımları gizler. Öğrenci1'in "iki backup kapalıyken ilk SET ~2 sn sürdü" gözlemi de bununla ilgili: Windows'ta ölü bir backup'ı fark etmek timeout'a (1 sn) kadar sürüyor. Gecikme ölçümlerinde işletim sistemi raporda belirtilmeli.
- **Durum:** Gerçek kümede backup'lar açılışta SYNC deniyor; primary SYNC'i henüz `serve_sync`'e yönlendirmediği için `ERR UNKNOWN` dönüyor, backup uyarı loglayıp devam ediyor. Bekleyen: `server.py`'de `handle_client` içinde SYNC → `serve_sync` bağlantısı (Öğrenci1).




## 2026-11-19 (Öğrenci1, Level 2: backup rolü ve SYNC bağlantısı)

- **Karar:** Backup'a gelen client `SET`'i `ERR NOT_PRIMARY <primary portu>` alıyor; `REPL` → `apply_replicated` → `OK` (depo doluysa `ERR FULL`).
- **Karar:** Primary'de `SYNC <port>`, `handle_client` içinde `serve_sync`'e veriliyor (çok satırlı cevap); backup host'u bağlantının adresinden, portu istekten alınıyor.
- **Karar:** Yanlış role gelen istek (primary'ye ya da rolsüz sunucuya `REPL`, backup'a ya da rolsüz sunucuya `SYNC`) `ERR UNKNOWN` alıyor. Yeni bir kural değil: protokol.md bölüm 3'teki "bilinmeyen komut → ERR UNKNOWN" kuralı uygulanıyor.
- **Gözlem (gerçek küme, 1 primary + 2 backup):** 100 SET sonrası üç sunucuda da STATS 100; backup kapatılıp 50 SET yapıldı, yeniden açılınca SYNC sonrası üçü de eşit; yazma sürerken yeniden başlatılan backup da primary ile aynı; primary kapalıyken GET backup'tan çalıştı, SET hata verdi.

## 2026-11-20 (Öğrenci3, Level 2 Aşama C: test_cluster)

- **Karar:** `tests/test_cluster.py` gerçek 3 sunucuyla (ayrı süreçler, `start_cluster()`) çalışıyor; hiçbir şey taklit edilmiyor. Her test kendi boş portlarını işletim sisteminden alıyor, açık bir kümeyle çakışmıyor.
- **Kapsam (8 test):** 100 SET üç sunucuda aynı; güncelleme kopyalanıyor; backup client SET'ini `ERR NOT_PRIMARY` ile reddediyor; `ClusterClient` backup'tan primary'ye yönleniyor; primary kapalıyken GET backup'tan, SET hata (failover yok); backup kapat → yaz → aç → SYNC ile yetişiyor ve REPL yeniden geliyor; yazma sürerken SYNC'te kayıp yok; iki backup kapalıyken primary yazmaya devam ediyor ve ölü backup'ları tekrar beklemiyor.
- **Karar:** Backup yeniden açılınca `wait_ready` yalnızca "dinliyor mu" diye bakıyor, SYNC'in bitmesini değil. Testler bu yüzden backup'ın primary'ye yetişmesini en fazla 5 sn bekliyor (`wait_until`), sabit `sleep` kullanmıyor.
- **Hata (testin kendisinde):** "Yazma sürerken SYNC" testinin ilk sürümü, `serve_sync`'teki sıra bilerek bozulunca (önce snapshot, sonra `mark_alive`, araya 0,3 sn) da **geçti**. Neden: yazıcı 150 key'i döngüyle tekrar yazıyordu; pencerede kaybolan bir yazma, aynı key birkaç ms sonra yeniden yazılınca REPL ile telafi ediliyor ve iz bırakmıyordu. Çözüm: her yazma benzersiz bir key kullanıyor (en fazla 220, 256 sınırının altında).
- **Ölçüm (mutasyon denemesi, Linux):** Düzeltilmiş testle doğru kod 3/3 geçti; bozuk sırayla 3/3 başarısız oldu, backup her seferinde 29 key eksik kaldı (ör. `w099`: primary'de `VALUE v99`, backup'ta `NOT_FOUND`).
- **Ders:** Bir testin geçmesi, beklenen hatayı yakalayabildiğini göstermez. Testi önce bilerek bozulmuş kodla çalıştırıp kırmızıya döndüğünü görmek gerekir. Sürekli üzerine yazılan veri, kayıpları gizler (raporda 2.3 ve 5 için).
- **Hata (Windows'ta test_cluster ile bulundu, Replicator'da yarış):** `test_sync_yazma_surerken_kayip_yok` Windows'ta başarısız oldu: yeniden açılan backup 44 kayıtta kaldı, primary'de 145 vardı; SYNC'ten sonra hiç REPL gelmedi. Sıra: backup kapatılınca ona giden bir REPL ölü porta bağlanmaya çalışırken asılı kalıyor (Windows reddi ~2 sn geç bildiriyor, REPL 1 sn timeout'a kadar bekliyor). Bu sırada backup yeniden açılıp SYNC yapıyor ve `mark_alive` onu "alive" yapıyor. Ardından eski REPL timeout'la bitiyor ve `_mark_behind` onu yeniden "behind" yapıyor: eski bir başarısızlık, kendisinden sonra gelen `mark_alive`'ı eziyor. Linux'ta ret anında geldiği için eski REPL, backup açılmadan çok önce bitiyor ve yarış görünmüyor.
- **Tekrar üretme:** Cevap vermeyen sahte backup ile deterministik test (`test_eski_basarisizlik_yeni_mark_alive_i_ezmez`): REPL asılıyken `mark_alive` çağrılıyor, REPL timeout'la bitince durum `behind` (beklenen `alive`). Linux'ta da her seferinde başarısız.
- **Düzeltme önerisi (Öğrenci1'in onayıyla):** Her backup için bir nesil sayacı (`generation`). `mark_alive` sayacı artırır; REPL başlarken o anki nesli okur; başarısız olursa backup'ı yalnızca nesil değişmemişse "behind" yapar. Arada `mark_alive` olduysa başarısızlık yok sayılır. Güvenli, çünkü o REPL'in taşıdığı yazma `mark_alive`'dan sonra alınan SYNC snapshot'ında zaten var.
- **Ders:** Durum değiştiren eşzamanlı işlemlerde "son yazan kazanır" yetmez; eski bir sonucun yeni bir kararın üzerine yazmaması için sürüm/nesil bilgisi gerekir (seq ile aynı fikir, bu kez Replicator'ın durum tablosunda). Ayrıca: yarış, yalnızca zamanlaması farklı bir platformda (Windows) ortaya çıktı.
- **Rapor için (Fragestellung, 2.3, 5, 6):** Bu hata araştırma sorusunun "bir düğüm çökünce veri erişilebilir kalıyor mu?" kısmına doğrudan cevap veriyor. (1) Replikasyon tek başına yetmez; asıl zor kısım düğümün **geri dönüşü**: backup çöktüğünde veri kaybolmadı, ama geri katılırken eski bir mesaj yeni durumu bozdu ve backup **sessizce** geride kaldı (hata mesajı yok, yalnızca entegrasyon testi fark etti). (2) Çözüm, dağıtık sistemlerin temel bir fikrinin küçük bir örneği: bayat mesajları sürüm numarasıyla tanımak. Projede iki kez kullanıldı: veri için `seq` (eski değer yeni değeri ezmesin), düğüm durumu için `generation` (eski başarısızlık yeni "alive" kararını ezmesin). Raft'taki **term** numarası aynı amaçla var: düşük term'li mesaj reddedilir (Ongaro & Ousterhout 2014); bu, Level 2'yi Level 5'e ve literatüre bağlar. (3) Hata yalnızca Windows'ta göründü: dağıtık sistemlerdeki hatalar zamanlamaya bağlıdır, test ortamı ile gerçek ortamın zamanlaması farklıysa gizli kalabilir. Ayrıca test yazımı dersi (bir önceki madde grubu): bir testin geçmesi, hatayı yakalayabildiğini göstermez.


## 2026-11-20 (Öğrenci3, Level 2 Aşama C: gecikme ölçümü)

- **Yöntem:** `tests/measure_latency.py`. Üç düzen, her biri yeni bir kümede: 1 kopya (tek rolsüz sunucu), 2 kopya (primary + 1 backup), 3 kopya (primary + 2 backup). Tek client, tek bağlantı; 1.000 SET sırayla, ilk 50'si ısınma (sayılmıyor). Her düzen 3 kez ayrı kümede ölçüldü, tabloda üç ölçümün medyanı. Key'ler 200'lük havuzda dönüyor (256 sınırı).
- **Sistem:** Windows 11, Python 3.13.15, AMD64; sunucular ve client aynı makinede (loopback).

**Value 100 karakter** (iki ayrı çalıştırma, medyan ms):

| Kopya | Çalıştırma 1 | Çalıştırma 2 | Oran (1 kopyaya göre) |
|---|---|---|---|
| 1 | 0,030 | 0,028 | 1,00× |
| 2 | 0,063 | 0,060 | 2,06× / 2,14× |
| 3 | 0,090 | 0,098 | 2,95× / 3,51× |

**Value 4.080 karakter** (en büyük değer):

| Kopya | Ortalama (ms) | Medyan (ms) | p95 (ms) | Min (ms) | Max (ms) | Oran |
|---|---|---|---|---|---|---|
| 1 | 0,040 | 0,032 | 0,064 | 0,028 | 0,130 | 1,00× |
| 2 | 0,069 | 0,064 | 0,094 | 0,060 | 0,324 | 1,99× |
| 3 | 0,110 | 0,103 | 0,158 | 0,094 | 0,391 | 3,21× |

- **Gözlem:** Gecikme kopya sayısıyla yaklaşık doğrusal artıyor; her backup ~0,03 ms, yani yaklaşık bir istek-cevap süresi ekliyor. En küçük değerlerde de aynı: 1 kopya ~0,025 ms, 3 kopya ~0,085 ms.
- **Açıklama:** `Replicator` REPL'leri backup'lara **sırayla** gönderiyor (birinin cevabını bekleyip sonra diğerine). Replikasyon senkron olduğu için primary OK'yi ancak hepsi bitince dönüyor; süreler toplanıyor.
- **Gözlem:** 4.080 karakterlik value, 100 karakterliğe göre neredeyse aynı süre veriyor. Loopback'te süreyi veri miktarı değil, mesaj başına sabit maliyet (sistem çağrıları, thread uyanması, Python) belirliyor.
- **Gözlem:** Aynı ölçüm iki kez yapılınca 3 kopyadaki oran 2,95× ile 3,51× arasında değişti. Mikrosaniye düzeyinde işletim sistemi zamanlaması sonucu etkiliyor; tek ölçüme güvenilmemeli, tekrar ve medyan kullanılmalı. Ortalama, ara sıra yavaşlayan tek istekler (max sütunu) yüzünden medyandan yüksek.
- **Sınır (rapor için):** Ölçüm tek makinede, loopback üzerinden. Gerçek bir ağda bir istek-cevap süresi ~0,1–1 ms ve üzeri olur; mutlak değerler büyür ama yapı aynı kalır: her senkron kopya bir gidiş-dönüş ekler.
- **İyileştirme fikri (Ausblick):** REPL'ler backup'lara paralel gönderilirse 3 kopyadaki gecikme yaklaşık 2 kopya düzeyine iner (en yavaş backup belirler). Bedeli: daha karmaşık kod (thread havuzu ya da asenkron G/Ç) ve hata durumlarının yönetimi.




## 2026-11-21 (Öğrenci1, Level 3: ring.py ve sunucuda sahiplik kontrolü)

### ring.py

- **Karar:** Yerleştirme kuralı yalnızca `common/ring.py`'de; client, sunucu ve ölçüm betikleri `make_placement()` üzerinden kullanıyor. Kural iki yerde yazılsaydı küçük bir fark, client'ın key'i bir sunucuya, sunucunun ise başka bir sunucuya ait saymasına yol açardı.
- **Karar:** `stable_hash` = md5 özetinin ilk 8 baytı, big-endian, işaretsiz 64-bit. Python'un `hash()`'i kullanılmadı: metinlerin hash'i her süreçte rastgele bir tuzla hesaplanıyor (`PYTHONHASHSEED`), yani client ve sunucu aynı key için farklı sayı bulurdu. 64 bit, sanal noktaların çakışmasını pratikte imkânsız kılıyor. Testte dört sabit değer var, biri Türkçe karakterli (`"şehir"`): UTF-8 kullanıldığını kanıtlıyor.
- **Karar:** Düğüm kimliği her yerde `node_id(host, port)` = `"127.0.0.1:5000"`. `localhost` ile `127.0.0.1` metin olarak farklı ve iki ayrı düğüm sayılıyor; bunu bilerek bir testle belgeledik (Level 2'deki `mark_alive` tuzağının aynısı).
- **Karar:** Varsayılan 50 sanal düğüm. Tek noktayla dağılım çok dengesiz (10.000 key, 3 sunucu: 4.808 / 863 / 4.329); 50 noktayla 3.573 / 3.279 / 3.148.
- **Karar:** Arama `bisect_right` ile: key'in hash'i bir noktanın konumuna tam eşitse bir SONRAKİ noktaya gidiyor. İki seçenek de doğru olurdu; önemli olan herkesin aynısını kullanması. Öğrenci3'e bildirildi; `test_noktaya_esit_hash_sonrakine_gider` bu kararı sabitliyor.
- **Karar:** Noktalar `(konum, sunucu)` çifti olarak sıralanıp iki paralel listeye (`_hashes`, `_owners`) ayrılıyor; `bisect` yalnızca sayı listesinde arama yapabiliyor. Sıralama sayesinde sunucu listesinin sırası sonucu değiştirmiyor (ring'de sıra önemsiz, `mod N`'de önemli; ikisi de test edildi).
- **Karar:** Listede aynı sunucu iki kez varsa `ValueError`. Sözleşmede yoktu; eklenmezse `nodes_for` hiç bulamayacağı kadar farklı sunucu arayıp sonsuz döngüye girerdi.
- **Karar:** `nodes_for(key, n)` Level 3'te kullanılmıyor ama şimdiden yazıldı: Level 4'te key'in kopyalarının gideceği sunucular.
- **Ölçüm (10.000 key, 3 → 4 sunucu; hash deterministik olduğu için platformdan bağımsız):** `mod N` ile key'lerin %75,2'si yer değiştirdi; ring ile (50 vnode) %20,7 ve taşınan key'lerin HEPSİ yeni sunucuya gitti, eski sunucular arasında hiç değiş tokuş olmadı. Bu, consistent hashing'in tanımlayıcı özelliği; `test_dugum_eklenince_tasinan_key_yeni_dugume_gider` bunu sınıyor.
- **Mutasyon denemesi:** `ring.py` bilerek 7 şekilde bozuldu, her seferinde en az bir test kırıldı:

| Bozulma | Kırılan test |
|---|---|
| `bisect` sonucu bir kaydırıldı | 5 |
| `bisect_right` yerine `bisect_left` | 1 |
| Sardırma (sondan başa dönüş) kaldırıldı | 2 |
| md5 yerine Python `hash()` | 1 |
| big-endian yerine little-endian | 1 |
| `nodes_for` aynı sunucuyu iki kez alabiliyor | 2 |
| Nokta adı `"node#i"` yerine `"nodei"` | 1 |

- **Ders:** `test_referans_ile_ayni`, `node_for`'u en basit yoldan (listeyi baştan sona tarayarak) hesaplayan ikinci bir yöntemle karşılaştırıyor. `bisect` kaydırma hatasını yakalayan asıl test bu; tek tek elle seçilmiş örnekler bu tür bir hatayı kolayca kaçırırdı.

### server.py (--cluster)

- **Karar:** Sunucu da her `SET`/`GET`'te sahibi hesaplıyor; ait değilse `ERR WRONG_NODE <port>` döndürüyor ve yazmıyor. Neden: yerleştirmeye client karar veriyor, ama yanlış yapılandırılmış bir client aynı key'i iki sunucuya yazabilirdi. Sunucunun kontrolü "her key yalnızca sahibinde" kuralını client hatasına karşı koruyor (Redis Cluster'daki `MOVED` yönlendirmesine benzer).
- **Karar:** Kontrol `execute_request`'te, ayrıştırmadan SONRA: biçim hatası olan bir satır (`ERR KEY`, `ERR VALUE`) sahipliğe bakılmadan reddediliyor. `STATS` kontrol edilmiyor; her sunucu kendi sayısını veriyor, toplamı client hesaplıyor.
- **Karar:** Ring açılışta bir kez kuruluyor (`make_placement`), her istekte değil.
- **Karar:** Sunucu kendi kimliği listede yoksa açılmıyor: öyle bir sunucu hiçbir key'in sahibi olamaz ve her isteği reddederdi; hatayı açılışta göstermek, çalışırken anlamsız `WRONG_NODE` cevapları vermekten iyi.
- **Karar:** `--cluster` ile `--role` birlikte verilemiyor (sharding + replikasyon Level 4); `--placement`/`--vnodes` yalnızca `--cluster` ile geçerli. Hatalı kombinasyon, sunucu soket açmadan çıkış kodu 2 ile reddediliyor.
- **Karar:** Küme ayarlarını kuran kısım ayrı bir fonksiyon (`cluster_settings`); böylece sunucu başlatmadan test edilebiliyor.
- **Karar (geçici):** `format_wrong_node` ve `load_shard_config` henüz yok (Öğrenci2). Beklememek için `server.py`'nin başına, sözleşmeye (bölüm 3.2–3.3) uyan geçici yedekler kondu (`TODO(Level 3)` bloğu, `try/except ImportError`). Gerçek fonksiyonlar gelince yedekler kendiliğinden devre dışı kalıyor; final PR'dan önce silinecek. Level 2'de `sync.py` için de aynı yöntem kullanılmıştı; Öğrenci2'nin dosyalarına dokunulmadığı için çakışma yok.
- **Gözlem (gerçek 3 sunucu, 600 key):** Sahibi olmayan sunucuya giden 1.200 `GET`'in hepsi `ERR WRONG_NODE` aldı; her key yalnızca sahibinde.
- **Gözlem (port seçimi dağılımı değiştiriyor):** Aynı 600 key, portlar 5000–5002 iken 191 / 202 / 207 dağılıyor; portlar 5400–5402 iken 153 / 168 / 279 ve bir sunucu 256'da dolup 23 key `ERR FULL` alıyor. Sanal noktaların konumu sunucu kimliğinin hash'ine bağlı, yani aynı vnode sayısıyla bile dağılım hangi sunucuların seçildiğine göre değişiyor. "768 kayıt yalnızca teorik üst sınır" iddiasının somut örneği (rapor bölüm 5 ve 2.4).
- **Test:** Windows'ta 215 test geçti (76 sn); Level 1 ve Level 2 testleri değişmeden geçiyor.

### Açık

- Öğrenci2'nin `protocol.py` 1.2 ve `config.py` değişiklikleri gelince geçici yedekler silinecek.
- `ShardedClient` ve `start_cluster` sharding modu gelince gerçek kümede 600 key denemesi.


## 2026-11-25 (Öğrenci3, Level 3: start_cluster, ölçümler, entegrasyon testleri)

### start_cluster.py (sharding modu)

- **Karar:** Mod dosyadan anlaşılıyor: sunucularda `role` alanı yoksa Level 3 (sharding), varsa Level 2. Böylece tek bir komut iki level'ı da açıyor; `--placement` / `--vnodes` yalnızca Level 3 dosyasıyla kabul ediliyor.
- **Karar:** Yapılandırma dosyasının yolu sunuculara mutlak yol olarak veriliyor; sunucular depo kökünde başladığı için göreli bir yol orada başka bir dosyayı gösterebilirdi.
- **Karar (geçici):** `load_shard_config` henüz yok (Öğrenci2). Kodu ikinci kez yazmamak için Öğrenci1'in `server.py`'deki geçici yedeği import ediliyor (`TODO(Level 3)`); gerçek fonksiyon gelince kendiliğinden o kullanılıyor.
- **Karar:** `write_shard_config()` test ve ölçüm betiklerinin geçici yapılandırma dosyası yazması için.

### measure_rebalance.py (sunucusuz)

- **Yöntem:** 10.000 key, düzenler mod N ve ring (vnode 1, 10, 50, 200); 3 -> 4 ve 4 -> 3 sunucu. Ring sonucu sunucu adlarına (dolayısıyla portlara) bağlı olduğu için 5 port kümesiyle tekrarlandı (5000, 5100, ... 5400); tabloda en küçük – en büyük.
- **Platformdan bağımsızlık:** Windows 11 ve Linux'ta sayılar her hücrede birebir aynı çıktı (md5 deterministik).

| Düzen | Beklenen | 3 -> 4 yer değiştiren | Eski sunucular arasında taşınan |
|---|---|---|---|
| mod N | ~%75 | %75,0 | 5.046 |
| ring, vnode 1 | ~%25 | %19,3 – %51,2 | 0 |
| ring, vnode 10 | ~%25 | %20,9 – %36,2 | 0 |
| ring, vnode 50 | ~%25 | %18,3 – %25,9 | 0 |
| ring, vnode 200 | ~%25 | %24,3 – %26,1 | 0 |

| Düzen (3 sunucu, ideal 3.333) | En büyük / ideal | Std. sapma (idealin %'si) |
|---|---|---|
| mod N | 1,00 | 0,4 |
| ring, vnode 1 | 1,45 – 2,16 | 42,9 – 83,1 |
| ring, vnode 10 | 1,14 – 1,36 | 12,5 – 26,8 |
| ring, vnode 50 | 1,06 – 1,40 | 4,5 – 28,6 |
| ring, vnode 200 | 1,04 – 1,09 | 2,9 – 6,7 |

- **Gözlem (araştırma sorusunun cevabı):** mod N'de sunucu eklenince key'lerin dörtte üçü yer değiştiriyor ve bunların çoğu (5.046) yeni sunucuya değil, **eski sunucular arasında** gidip geliyor. Ring'de yer değiştiren key'lerin hepsi yeni sunucuya gidiyor; eski sunucular arasında taşınan key sayısı her düzende ve her port kümesinde **0**. Bu, consistent hashing'in tanımlayıcı özelliği.
- **Gözlem (değiş tokuş):** mod N en dengeli dağıtımı veriyor (sapma %0,4), ama yeniden dağıtımda en kötüsü. Ring yeniden dağıtımda iyi, ama dengeyi ancak yeterince sanal düğümle sağlıyor.
- **Gözlem:** Az sanal düğümle ring'in sonucu port kümesine göre çok oynuyor (vnode 1: yer değiştirme %19 ile %51, bir port kümesinde bir sunucuya yalnızca 52 key). vnode 200'de aralık %24–26'ya daralıyor. Raporda tek sayı yerine aralık verilmeli.
- **Gözlem:** 3 -> 4 ile 4 -> 3 aynı çıkıyor (aynı key'ler ters yönde taşınıyor). mod N'in port kümesinden etkilenmemesi de beklenen: mod N sunucuların adına değil yalnızca sırasına bakıyor.

### measure_first_full.py (gerçek küme + tahmin)

- **Yöntem:** 3 sunucu (portlar 5000–5002), benzersiz key'ler tek tek sahibine yazılıyor (`make_placement` + `KVClient`; ShardedClient beklenmedi). Her düzen 5 farklı key kümesiyle. Aynı sayılar ring.py ile sunucusuz olarak da **önceden hesaplanıyor**; ölçüm ile tahminin birebir aynı olması bekleniyor.
- **Sonuç (Windows 11; Linux'ta da aynı):**

| Düzen | İlk ERR FULL (medyan) | Aralık | 600 key'de ERR FULL (medyan) | 600 key sığdı | Tahmin = ölçüm |
|---|---|---|---|---|---|
| mod N | 742 | 706 – 761 | 0 | 5/5 | 5/5 |
| ring, vnode 1 | 539 | 488 – 561 | 33 | 0/5 | 5/5 |
| ring, vnode 10 | 577 | 532 – 651 | 10 | 1/5 | 5/5 |
| ring, vnode 50 | 728 | 688 – 748 | 0 | 5/5 | 5/5 |
| ring, vnode 200 | 722 | 688 – 744 | 0 | 5/5 | 5/5 |

- **Gözlem:** Teorik üst sınır 768, ama ilk ERR FULL en iyi durumda bile ~720–740. key'de geliyor; vnode 1'de ~540. key'de. "3 sunucu = 768 kayıt" yalnızca teorik üst sınır (Fragestellung'daki "Kapazität wächst mit der Knotenzahl" iddiası Fazit'te nitelendirilmeli).
- **Gözlem:** 600 key demosu vnode 1'de hiç, vnode 10'da 5 denemeden yalnızca birinde sığdı; vnode 50 ve 200'de her zaman sığdı. Varsayılan 50 vnode seçimi bu yüzden doğru.
- **Mutasyon denemesi:** Sunucunun kapasitesi bilerek 255'e düşürülünce tahmin ile ölçüm 4/4 çalıştırmada uyuşmadı (ör. tahmin 733, ölçüm 724). Karşılaştırma, sunucudaki bir sınır hatasını yakalıyor.

### test_sharding_cluster.py

- **Karar:** Testler rastgele boş portlar kullanıyor; dağılım portlara bağlı olduğu için sabit sayı beklenmiyor. Test, seçilen portlarla her SET'in sonucunu (OK ya da ERR FULL) ve her sunucunun STATS'ını make_placement ile önceden hesaplıyor ve **birebir** eşitlik bekliyor. Şanssız bir port kümesinde de (bir sunucu 256'yı aşıyor) doğru çalışıyor; kontrol "yaklaşık" değil "tam".
- **Kapsam (ring ve mod N için 5'er test):** 600 key tahmine birebir uyuyor ve toplam 256'yı aşıyor; her key yalnızca sahibinde (diğer sunucular `ERR WRONG_NODE <sahip>`); yanlış sunucuya SET yazılmıyor; bir sunucu kapalıyken yalnızca onun key'leri okunamıyor (replikasyon yok, Level 4'ün gerekçesi); ShardedClient testi (Öğrenci2'nin kodu gelene kadar atlanıyor).
- **Mutasyon denemesi:** Sunucu bilerek bir fazla sanal düğüm kullanınca ring testleri başarısız oldu.
- **Test:** Windows 11'de 225 test (2 atlandı), 199 sn.

### Açık

- ShardedClient gelince `test_sharded_client` çalışacak; `load_shard_config` gelince start_cluster'daki geçici import silinecek.
- Rapor için grafik: yer değiştirme oranı (düzen başına çubuk, aralık hata çubuğu) ve ilk ERR FULL (vnode sayısına göre).

<!-- docs/notlar.md dosyasının SONUNA, kendi tarih başlığınızın altına eklenecek taslak (rapor malzemesi) -->

### Öğrenci2, Level 3 (25.11.2026)

**Yapılanlar:** protokol 1.2 (`ERR WRONG_NODE`), `load_shard_config`, `servers_level3.json`,
`ShardedClient` ve CLI (`--cluster`, `--placement`), `demo_level3.py`.

**Tasarım kararları (rapor: 2.x / Diskussion)**
- *Yerleştirme kararı client'ta.* Artı: tek adımda doğru sunucuya gidilir, sunucular birbirini
  bilmek zorunda değildir. Eksi: her client yapılandırmayı bilmek zorundadır; eski ya da farklı
  bir dosya yanlış sunucuya yazdırır. Çözüm: sunucu `WRONG_NODE` ile düzeltir (Redis Cluster'daki
  MOVED yönlendirmesine benzer). İkinci WRONG_NODE'da client hata verir: bu, dosyaların farklı
  olduğunun işaretidir ve sessizce dolaşmak yerine görünür kılınır.
- *Failover yok.* Sahip kapalıysa komut başarısız olur; başka sunucuya yazmak aynı key'in iki
  yerde bulunmasına yol açardı. Demo bunu gösterir: kapanan sunucunun key'leri tam olarak okunamayanlardır.
- *Eksik STATS toplamı hata verir.* Ulaşılamayan sunucuyu sessizce atlayan bir toplam, veri
  kaybı gibi görünürdü.
- *Doğrulama kodu tek yerde.* `load_servers` ve `load_shard_config` aynı yardımcıları kullanır
  (`_read_json`, `_check_address`): iki kopya zamanla birbirinden ayrılırdı. Karşılığında Level 2
  kodu değişti; mevcut testler bu değişikliği güvence altına aldı.
- *Sözleşme testi.* `config.py` izin verilen yerleştirme adlarını listeler, `ring.py` uygular;
  bir test ikisinin uyuştuğunu doğrular (iki dosya arası arayüz sözleşmesi).

**Öğrenilenler**
- Mutasyon denemesi: 19 bilerek bozulmuş sürümün hepsini testler yakaladı (protokol/config 9, client 10).
- Yeni testler `KVClient.close()` içinde var olan bir hatayı ortaya çıkardı: `makefile()` okuyucusu
  kapatılmıyordu, dosya tanıtıcısı çöp toplamaya kadar açık kalıyordu (ResourceWarning).
- Betik farkı: PowerShell ile `Get-Content` kodlamayı belirtmeden okuyunca Türkçe karakterler bozuldu;
  `-Encoding utf8` gerekti. Ekip Windows'ta çalıştığı için komutlar kabuğa göre belgelenmeli.



## 2026-11-26 (Öğrenci1, Level 3: kapanış)

- **Tamamlandı:** `server.py`'deki geçici yedekler (`TODO(Level 3)` bloğu, `format_wrong_node` ve `load_shard_config`) silindi; ikisi artık doğrudan `common.protocol` ve `common.config`'ten import ediliyor. Yalnızca yedeğin kullandığı `import json` ve `DEFAULT_VNODES` da kaldırıldı. `test_server.py`'deki `TestLoadShardConfig` artık Öğrenci2'nin gerçek fonksiyonunu sınıyor ve değişmeden geçiyor; yani yedek sözleşmeye uygun yazılmıştı.
- **Kontrol:** `start_cluster` geçici olarak bu yedeği `server.py`'den import ediyordu (Öğrenci3, 25.11). Öğrenci3 bunu 26.11'de `common.config`'e çevirmişti; silme sonrası hiçbir dosya `server.py`'ye bu yolla bağlı değil.
- **Gözlem (gerçek küme: `start_cluster --config servers_level3.json` + `ShardedClient`):** 600 `SET`'in hepsi `OK`; sunuculara 207 / 191 / 202 dağıldı, client'ın toplam `STATS`'ı 600. 60 key, sahibi olmayan sunucularda doğrudan sorulunca 120 isteğin 120'si `ERR WRONG_NODE` aldı. Sunucu, Öğrenci2'nin client'ı ve Öğrenci3'ün küme betiği birlikte doğru çalışıyor.
- **Test:** Windows'ta 287 test geçti (235 sn). Süre, yeni küme testleri ve Windows'un kapalı porta bağlanmayı ancak timeout ile reddetmesi yüzünden uzun; aynı testler Linux'ta 19 sn sürüyor.
- **Açık (Level 3'ten bağımsız):** `server.py`'de Level 2'den kalan `TODO: translate log and help texts from Turkish`. Türkçe log ve `--help` metinleri başka dosyalarda da var; teslimden önce ekipçe tek seferde çevrilecek.

## 2026-11-29 (Öğrenci1, Level 4: kopyalı sharding, Aşama A ve B)

Hedef: her key iki farklı sunucuda dursun; bir sunucu kapanınca key kaybolmasın. Level 3'teki tek sahip yerine artık her key'in bir **sahip listesi** var: ring'de key'den sonra gelen ilk iki farklı sunucu.

### Aşama A: ring.py, store.py, replication.py (commit c3b51fd)
- **`make_owners(mode, nodes, n)`:** key → `[sahip, yedek, …]`. `ring` modunda `HashRing.nodes_for(key, n)`, `modn` modunda listede ardışık n sunucu. `n=1` iken 10.000 key'de `make_placement` ile birebir aynı sonuç veriyor (test var): Level 3 bozulmuyor. `n` sunucu sayısından büyükse `ValueError`, çünkü aynı sunucu iki kez sayılırsa ikinci kopya aslında yok demektir.
- **Lamport saati (`Store(node_index, stride=16)`):** Level 2'de seq'i yalnızca primary üretiyordu, artık iki sahip de yazabiliyor. İki sunucu kendi sayacını tutarsa aynı seq iki farklı yazmaya verilebilir ve "hangisi yeni" sorusu cevapsız kalır. Çözüm: `seq = saat * 16 + node_index`.
  - Son kısım sunucunun listedeki sırası olduğu için iki sunucu asla aynı seq'i üretmez; eşitlik olmaz.
  - Gelen her REPL'de `saat = max(saat, seq // 16)`: bir sunucu diğerinin yazdığını gördükten sonra yaptığı yazma her zaman daha büyük seq alır (Lamport 1978). Test: 1601'i gören 1 numaralı sunucunun sonraki yazması 1617.
  - Bedeli: en fazla 16 sunucu (`MAX_NODES`). Ödev için yeterli; daha fazlası için stride büyütülür.
- **`set_ex` ve `remove_if_seq`:** `set_ex` key'in yeni mi oluştuğunu da söylüyor (geri alma kararı buna bağlı). `remove_if_seq(key, seq)` key'i yalnızca saklı seq hâlâ bizimkiyse siler; arada daha yeni bir yazma geldiyse ona dokunmaz.
- **`replicate(..., targets=[...])`:** hedef başına sonuç döndürüyor: `ok`, `full`, `down`, `skipped`. Level 4'te `full` gelince hedef "behind" işaretlenmiyor, çünkü sorun senkron kaybı değil; yazan sunucu kendi yazmasını geri alıyor. Level 2 (`targets=None`) davranışı aynı kaldı.
- **Test:** 319 test (Windows'ta 240 sn). 10 bilerek bozulmuş sürümün hepsi yakalandı (saat güncellemesi silinmiş, `remove_if_seq` seq'e bakmıyor, `created` hep True, `modn` başa dönmüyor vb.).

### Aşama B: server.py (commit cd9e9cc)
- **Sahiplik:** `replicas ≥ 2` iken SET/GET/REPL yalnızca key'in iki sahibinde kabul ediliyor. Üçüncü sunucu `ERR WRONG_NODE <ilk sahibin portu>` diyor. İlk sahip seçildi çünkü Level 3'teki tek sahip de oydu; client'ın yönlendirmesi değişmiyor.
- **Yazma yolu (`replicated_set`):**
  1. Önce kendi deposuna yaz. Hata varsa (KEY / VALUE / kendi deposu dolu) dön; kimseye kopya gönderme.
  2. Diğer sahibe REPL gönder (kendine değil). Depo kilidi bu sırada bırakılmış durumda, çünkü bu ağ işi.
  3. Diğer sahip `full` dediyse **ve key burada yeni oluştuysa** geri al ve `ERR FULL` dön. Geri almasaydık client hata görmeyecek ama key sessizce tek kopyada kalacaktı.
  4. Key zaten vardıysa (güncelleme) geri alma yok: diğer sahipte de var, orada FULL çıkmaz.
  5. `down` / `skipped` → yine `OK`. Key şimdilik tek kopyada; diğer sunucu dönünce SYNC ile alacak. Burada erişilebilirliği seçtik: bir sahip kapalıyken yazmaları reddetmek Level 4'ün amacına (kapanan sunucuya rağmen çalışmak) ters düşerdi.
- **REPL kabulü:** Level 2'de yalnızca backup kabul ediyordu, artık key'in sahibi olan her sunucu. REPL bir daha iletilmiyor (iki sahip arasında döngü olmasın; test var).
- **`--replicas`:** önce komut satırı, yoksa dosyadaki `"replicas"`, o da yoksa 1. `replicas=1` iken kod Level 3 yolundan geçiyor; eski 319 testin hepsi değişmeden geçti. Hatalı değer, 16'dan fazla sunucu ya da `--cluster` olmadan `--replicas` → çıkış kodu 2.
- **Gözlem (gerçek 3 sunucu, `--replicas 2`):**
  - 150 key yazıldı, her biri iki sahipten dönüşümlü. Diğer sahipten okununca aynı değer geldi, üçüncü sunucu doğru portu gösterdi. `STATS` 105 / 106 / 89, toplam 300 = 2 × 150: her key iki kez sayılıyor (STATS kopya sayar, farklı key saymaz).
  - Bir sunucu 256 key ile dolduruldu. Sahipleri o sunucu olan yeni bir key öbür sahibe yazılınca `ERR FULL` döndü ve key orada da kalmadı (`STATS 0`). Dolu sunucudaki var olan bir key'in güncellenmesi `OK`.
- **Test:** 332 test (Windows'ta 231 sn). 7 bozulmuş sürümden 6'sı yakalandı. Yakalanmayan "replicas üst sınır kontrolü silinmiş" sürümü: `make_owners` aynı hatayı kendisi de verdiği için davranış değişmiyor; kontrol yalnızca daha erken ve açık bir hata mesajı için duruyor.

### Bilinen sınırlar (rapor: Diskussion)
- **Geri alma 2PC değil.** Yazma önce yerelde yapılıyor, sonra gerekirse siliniyor. Bu arada (birkaç ms) başka bir client o key'i okuyup sonradan silinecek değeri görebilir. Sunucu tam bu arada çökerse key tek kopyada kalır. İki aşamalı commit bunu önlerdi ama her yazmada bir tur daha ve "hazır" durumunun saklanmasını gerektirirdi; ödevin ölçeği için bu basit yöntemi seçtik.
- **Aynı anda iki sahipten yazma:** daha büyük seq kazanır (last-writer-wins). Eşitlik olamaz ama iki yazmadan biri sessizce kaybolur; client ikisine de `OK` almıştır.
- **Dynamo ile fark:** Dynamo'daki preference list fikrini (ring'de ardışık n sunucu) aldık, ama sloppy quorum ve hinted handoff yok: sahip kapalıysa yazma başka bir sunucuya gitmiyor, tek kopyada kalıyor.

### Açık
- **SYNCING:** yeniden başlayan sunucu önce diğer sahiplerden veriyi çekmeli, bu sürede SET/GET'e `ERR SYNCING` demeli. `server.py`'de `TODO(Level 4, Stufe B)` olarak duruyor. Öğrenci2'nin protokol 1.3'ünü (`ERR_SYNCING`) ve Öğrenci3'ün `recover_from_peers` / `serve_sync(want=)` işini bekliyor.
- **Config:** `load_shard_config` henüz `"replicas"` alanını döndürmüyor (Öğrenci2). O zamana kadar sunucular `--replicas 2` ile başlatılıyor; alan eklenince kod değişmeden çalışacak.
- **main:** Aşama A ve B şu an yalnızca `level4-server` branch'inde; 1 Aralık'a kadar main'e alınacak.


## 2026-12-01 (Öğrenci2, Level 4: protokol 1.3, yapılandırma, failover client, demo)

**Yapılanlar (dal `level4-client`)**
- Aşama A: `ERR_SYNCING` (`common/protocol.py`); `load_shard_config` artık `"replicas"` döndürüyor
  (yoksa 1; tam sayı, `bool` değil, 1..sunucu sayısı) ve 16'dan fazla sunucuyu reddediyor;
  `servers_level4.json`.
- Aşama B: `ShardedClient(..., replicas=...)` failover ile; `last_server()`; `KVRoutingError`;
  `--cluster` kopya sayısını dosyadan okuyor. Sahte sunucudaki ResourceWarning düzeltildi
  (`_serve` soketi artık `finally` içinde kapatıyor).
- Aşama C: `scripts/demo_level4.py`, `measure_latency --level 4`, `protokol.md` 1.3, README Level 4 bölümü.

**Tasarım kararları (rapor notları)**
- *Failover client'ta (Level 3'teki yönlendirme gibi).* Sunucular birbirine istek iletmez, böylece
  basit kalırlar. Bedeli: her client sahibi önce dener; sahip kapalıyken her istek bir bağlantı
  denemesi kadar gecikir (Windows'ta ~2 sn). Düzeltmesi arıza tespiti / heartbeat (Level 5).
- *Neyin failover sebebi olduğu dar tutuldu:* yalnızca ulaşılamama, zaman aşımı ve `ERR SYNCING`.
  `NOT_FOUND`, `ERR FULL` gibi cevaplar sunucunun gerçek cevabıdır; diğer kopyaya sormak onları gizlerdi.
- *İkinci `WRONG_NODE` failover ile gizlenmez* (`KVRoutingError`). Bu bir yapılandırma hatasıdır;
  diğer kopyaya gidip "çalışıyor" görünmek hatayı fark edilmez hâle getirirdi.
- *`--replicas` client'ta yok.* Kopya sayısı client ile sunucuların ortak sözleşmesidir; tek kaynağı dosya.
- *`STATS` toplamı kopyaları sayar* (protokol 1.3). Farklı key sayısı ≈ toplam / replicas.
- *`ERR UNAVAILABLE` kaldırıldı:* 26.11'deki eski Level 4 taslağından kalmıştı, hiç uygulanmadı;
  geri alma artık `ERR FULL` ile (plan 3.1).
- *Okuma tek kopyadan (R = 1):* yedek geride kaldıysa eski değer okunabilir. CAP: burada
  erişilebilirlik seçildi; W + R > N bunu çözer ama bir sunucu kapalıyken okumayı imkânsız kılar.

**Gözlemler (Linux, Öğrenci1'in `level4-server` dalıyla birlikte; rapor için Windows'ta tekrarlanacak)**
- Testler: `level4-client` tek başına 328, `level4-server` ile birlikte 373 test geçti.
- Mutasyon denemesi: 9 bilerek bozulmuş sürümün hepsini testler yakaladı (protokol/config 4, client 5:
  SYNCING atlanmıyor, routing hatası failover'la gizleniyor, yedek önce soruluyor, failover hiç yok,
  `last_server` yanlış).
- Demo adım 1–3 geçti: 250 key → `STATS 500` (170 / 158 / 172); 5000 kapalıyken 250/250 okunabilir,
  5000'in sahibi olduğu 78 key'in hepsine yedek cevap verdi; kapalıyken 20 key yazıldı.
- Demo adım 4 (beklendiği gibi) **başarısız**: yeniden başlayan sunucu boş ve hemen hazır,
  20 key'e `NOT_FOUND` diyor. Sebep: sunucuda `SYNCING` durumu (Öğrenci1, Aşama B) ve
  `recover_from_peers` (Öğrenci3) henüz yok. Bu tam olarak `ERR SYNCING`'in önlediği yanlış cevap.
- Gecikme (Linux, medyan, 300 ölçüm): replicas 1 SET 0,057 / GET 0,054 ms; replicas 2 SET 0,136 /
  GET 0,057 ms; sahip kapalıyken GET 0,099 ms. SET'in ~2,4 katı senkron `REPL`'den; GET değişmiyor
  (tek kopyadan okuma). Linux reddedilen bağlantıyı anında bildiriyor; Windows'ta bu satır ~2 sn olacak.

**Açık**
- Geçici yedekler (`TODO(Level 4): TEMPORARY`): `make_owners` (`client.py`, `test_client_routing.py`,
  `demo_level4.py`, `measure_latency.py`) ve `MAX_NODES` (`config.py`) `level4-server` main'e girince
  silinecek; `stop_server` / `restart_server` / `wait_synced` (`demo_level4.py`) `level4-recovery` girince.
  Öğrenci3'ün `restart_server` imzası planla aynıysa (`running, port`) demo değişmeden çalışır.
- Windows'ta: tam test turu, `demo_level4`, `measure_latency --level 4` (gecikme tablosu rapora).

### Rapor bölüm 6 (Probleme) için madde listesi — Level 3–4 (ortak iş, plan bölüm 9)

Kaynak her maddenin sonunda (kim, notlar.md tarihi). Rapor yazarken ayrıntı oradan alınır.
Her madde: **problem** → nasıl fark edildi → çözüm / karar.

**Yerleştirme (Level 3)**
1. **Python `hash()` süreçten sürece değişiyor** (`PYTHONHASHSEED`): client ve sunucu aynı key için farklı
   sahip bulurdu. → md5 tabanlı `stable_hash`; testte Türkçe karakterli sabit değerler. (Öğrenci1, 21.11)
2. **Key'in hash'i bir noktaya tam eşitse hangi sunucu?** İki cevap da doğru, ama herkes aynısını seçmeli.
   → `bisect_right` (sonraki nokta), Öğrenci3'e bildirildi, bir test kararı sabitliyor. (Öğrenci1, 21.11)
3. **Listede aynı sunucu iki kez → `nodes_for` sonsuz döngü.** Sözleşmede yoktu, kod okurken bulundu.
   → `ValueError`. (Öğrenci1, 21.11)
4. **`localhost` ile `127.0.0.1` iki farklı düğüm** (kimlik metin olarak karşılaştırılıyor). Level 2'deki
   `mark_alive` tuzağının aynısı. → çözülmedi, kural: her yerde aynı yazım; bir test sınırı belgeliyor.
   (Öğrenci1 21.11, Öğrenci2 25.11)
5. **Aynı vnode sayısıyla bile dağılım port seçimine bağlı:** 5000–5002 → 191/202/207; 5400–5402 →
   153/168/279 ve 23 `ERR FULL`. → raporda tek sayı yerine aralık; testler sabit sayı değil, ring'den
   önceden hesaplanmış değeri bekliyor. (Öğrenci1 21.11, Öğrenci3 25.11)
6. **"3 sunucu = 768 kayıt" yalnızca teorik:** ilk `ERR FULL` vnode 50'de ~720–740, vnode 1'de ~540.
   → varsayılan 50 vnode; Fragestellung'daki kapasite iddiası Fazit'te nitelendirilecek. (Öğrenci3, 25.11)

**Ekip çalışması ve araçlar**
7. **Birbirini bekleyen fonksiyonlar** (`load_shard_config`, `format_wrong_node`, Level 4'te `make_owners`,
   `MAX_NODES`, `restart_server`). → sözleşmeye uyan geçici yedekler (`try/except ImportError`,
   `TODO(...)`), gerçek kod gelince siliniyor. Level 3'te yedeğin yerine gerçek fonksiyon gelince testler
   değişmeden geçti: yedek sözleşmeye uygundu. (Öğrenci1 21.11 + 26.11, Öğrenci3 25.11, Öğrenci2 01.12)
8. **Windows reddedilen bağlantıyı ~2 sn bekletiyor:** aynı testler Windows'ta 235 sn, Linux'ta 19 sn.
   Level 4'te sahip kapalıyken her GET bu kadar gecikiyor. → zaman sınırlı testlerde kısa `timeout`;
   gecikme tablosunda ayrı satır. (Öğrenci1 26.11, plan bölüm 11)
9. **Kaynak sızıntısı:** `KVClient.close()` `makefile()` okuyucusunu kapatmıyordu (ResourceWarning); Level 4'te
   aynı uyarı test sahte sunucusunda çıktı. → ikisi de kapatılıyor, test `fileno() == -1` ile doğruluyor.
   (Öğrenci2 25.11 + 01.12)
10. **Kodlama:** PowerShell `Get-Content` kodlama verilmeden Türkçe karakterleri bozdu. → `-Encoding utf8`;
    komutlar kabuğa göre belgeleniyor. (Öğrenci2, 25.11)
11. **Belge kayması:** `protokol.md` 5.4'teki eski Level 4 taslağı (rezervasyon + `ERR UNAVAILABLE`)
    plandaki kararlarla çelişiyordu; kodda hiç yoktu. → sürüm 1.3'te kaldırıldı. Ders: protokol
    belgesi her level başında plana karşı okunmalı. (Öğrenci2, 01.12)

**Replikasyon (Level 4)**
12. **İki sunucu da yazınca `seq` çakışır,** "hangisi yeni" cevapsız kalır. → Lamport saati,
    `seq = saat × 16 + sunucu_sırası`; bedeli en fazla 16 sunucu. (Öğrenci1, 29.11)
13. **Eşzamanlı yazma iki sahipte:** büyük `seq` kazanır (last-writer-wins); iki client da `OK` aldığı hâlde
    bir yazma sessizce kaybolur. Kopyalar yine de **aynı değerde birleşiyor**: 120 key, iki sahibe aynı anda
    5 tur yazma → farklı kalan key 0. (Öğrenci1 29.11; ölçüm Öğrenci2 01.12, Linux)
14. **Kapasite iki kopyada:** diğer sahip doluysa key tek kopyada kalırdı. → yerel yazma geri alınıyor
    (`remove_if_seq`), 2PC değil: kısa bir pencerede silinecek değer okunabilir. (Öğrenci1, 29.11)
15. **Yeniden başlayan sunucu boş:** toparlanma bitmeden `GET`'e `NOT_FOUND` derdi (yalan cevap).
    Demo adım 4 bunu gerçekten gösterdi (20 key'in 20'si `NOT_FOUND`). → `ERR SYNCING`, client diğer
    kopyaya gider. (Öğrenci2, 01.12)
16. **Arıza tespiti yok:** REPL'e bir kez cevap vermeyen eş "behind" olur ve SYNC isteyene kadar REPL almaz;
    yalnızca kısa süre ulaşılamayan bir eş sessizce geride kalır. → bilinçli sınır, heartbeat Level 5.
    (plan bölüm 11)
17. **Mutasyon denemesinin bulduğu gereksiz kontrol:** sunucudaki `replicas` üst sınır kontrolü silinince
    hiçbir test kırılmadı, çünkü `make_owners` aynı hatayı veriyor; kontrol yalnızca daha açık mesaj için.
    Ders: kırılmayan mutasyon her zaman eksik test demek değildir. (Öğrenci1, 29.11)

## 2026-12-04 (Öğrenci3, Level 4: toparlanma, entegrasyon testleri, ölçümler)

**Yapılanlar**

- `server/sync.py`: `serve_sync(..., want=...)` yalnızca isteyen sunucunun sahibi olduğu key'leri
  gönderiyor (yoksa yeniden başlayan sunucu başkalarının key'leriyle dolardı); `recover_from_peers`
  diğer bütün sunuculardan **paralel** çekiyor (Windows'ta kapalı eş başına ~2 sn kazanç). Dönüş
  `{eş: sayı | None}`: `None` = ulaşılamadı, `0` = o eşte bana ait key yoktu.
- `scripts/start_cluster.py`: `stop_server` (kill, çökme benzetimi), `restart_server` (aynı komut
  satırı, log'a ekler), `wait_synced` (`ERR SYNCING` bitene kadar; `probe0, probe1, ...` ile sahibi
  olduğu bir key'i kendisi bulur), `--replicas`.
- `server/server.py` (Öğrenci1'in `TODO(Level 4, Stufe B)` yeri, ekip onayıyla): `ready` bayrağı,
  toparlanırken `SET`/`GET` → `ERR SYNCING`, `SYNC`'e `want` ile cevap, açılışta `recover_from_peers`.
  Öğrenci2'nin geçici `make_owners`/`MAX_NODES`/yardımcı kopyaları kaldırıldı (level4-server main'de).
- `tests/test_replicated_cluster.py` (14 test, gerçek 3 sunucu): her key tam iki sahipte, `STATS`
  tahminle birebir, tek arızada 0 kayıp, iki arızada tam olarak tahmin edilen key'ler kayıp, 600 key
  yazınca reddedilenler tam tahmin edilenler ve hiçbir yerde kalmıyor, toparlanma, Lamport, sırayla
  çöküp dönme, `replicas = 1` Level 3 gibi. Mutasyon denemesi (5/5 yakalandı): yedeğe REPL yok, Lamport
  saati güncellenmiyor, `want` süzgeci yok, geri alma yok, toparlanma yok.
- `tests/measure_availability.py` (yeni), `tests/measure_first_full.py --replicas`, `plot_figures.py`:
  `abb_verfuegbarkeit` (yeni) ve `abb_erstes_err_full` iki seriyle (1 ve 2 kopya).

**Ölçüm 1: erişilebilirlik** (Windows 11 ve Linux; portlar 5000–5002; tahmin 10.000 key, ölçüm
250 key, her senaryo taze küme; tahmin = ölçüm **24/24**, aynı key'ler)

| Düzen | replicas | 1 sunucu kapalı (ort. / en kötü) | 2 sunucu kapalı (ort. / en kötü) |
|---|---|---|---|
| modN | 1 | %33,3 / %33,5 | %66,7 / %67,0 |
| modN | 2 | **%0** / %0 | %33,3 / %33,5 |
| vnode 1 | 1 | %33,3 / %48,8 | %66,7 / %91,5 |
| vnode 1 | 2 | **%0** / %0 | %33,3 / %48,8 |
| vnode 10 | 1 | %33,3 / %43,5 | %66,7 / %77,3 |
| vnode 10 | 2 | **%0** / %0 | %33,3 / %45,4 |
| vnode 50 | 1 | %33,3 / %36,2 | %66,7 / %68,8 |
| vnode 50 | 2 | **%0** / %0 | %33,3 / %37,3 |
| vnode 200 | 1 | %33,3 / %34,8 | %66,7 / %69,6 |
| vnode 200 | 2 | **%0** / %0 | %33,3 / %34,8 |

Gerçek kümede (250 key, vnode 50): tek arızada kayıp 92 / 77 / 81 → **0 / 0 / 0**; iki arızada
169 / 173 / 158 → 80 / 88 / 82.

Yorum: ortalama her düzende aynı (1/3, 2/3), çünkü her key eşit olasılıkla her sunucuda; vnode
yalnızca **en kötü durumu** belirliyor (vnode 1: tek bir sunucu key'lerin %49'unu tutuyor). N = 2
tek arızayı tamamen karşılıyor, iki arızada kayıp Level 3'ün tek arızadaki kaybına eşit.

**Ölçüm 2: ilk `ERR FULL`** (Windows 11; 5 key kümesi; tahmin = ölçüm **50/50**; Linux ile aynı)

| Düzen | 1 kopya (Level 3) | 2 kopya (Level 4) | 250 key sığdı (Level 4) |
|---|---|---|---|
| modN | 742 (706–761) | **369** (363–373) | 5/5 |
| vnode 1 | 539 (488–561) | **279** (271–290) | 5/5 |
| vnode 10 | 577 (532–651) | **283** (276–291) | 5/5 |
| vnode 50 | 728 (688–748) | **366** (353–380) | 5/5 |
| vnode 200 | 722 (688–744) | **365** (338–385) | 5/5 |

Üst sınır 768 → 384. vnode 50 sınırın %95'ine ulaşıyor, vnode 1/10 yalnızca ~%73'üne. Level 3
tablosu 25.11'deki ölçümle birebir aynı: `measure_first_full`'daki değişiklik eski davranışı bozmadı.

**Windows'ta görülen**

- `test_replicated_cluster`'ın 3 testi Windows'ta `KVTimeout` verdi, Linux'ta geçti. Sebep: sahip
  kapalıyken gelen **ilk** `SET`, sunucunun kapalı sahibe REPL denemesini bekliyor; Windows kapalı
  portu hemen reddetmediği için bu Replicator'ın 1 sn'lik timeout'unu dolduruyor, test client'ı da
  1 sn bekliyordu. Sonraki yazmalar beklemez (eş "behind"). → testte timeout 5 sn. Sistem hatası değil,
  bilinen sınır: **bir çöküşten sonraki ilk yazma ~1 sn gecikir**.
- VS Code'da açık kalan eski sekme, diskte güncellenen test dosyasının üstüne kaydedildi (Level 2'deki
  `notlar.md` olayının aynısı). → dosya değişirken ilgili sekmeler kaydedilmeden kapatılıyor.

**Rapor için**

- Evaluation (5): iki tablo + `abb_verfuegbarkeit`, `abb_erstes_err_full`. Ana cümle: tek arızada
  kayıp %33 → %0, bedeli kapasitenin yarıya inmesi (728 → 366).
- Probleme (6): "ilk yazma ~1 sn" ve paralel toparlanma (Windows'un bağlantı reddi davranışı).
- Fazit (8): N = 2 yalnızca tek arızaya dayanır; arıza tespiti olmadığı için geride kalan eş fark
  edilmez (Level 5).

## 2026-12-04 (Öğrenci2, Level 5 Aşama A: protokol 1.4, yapılandırma)

**Yapılanlar (dal `level5-election`)**
- `common/protocol.py` 1.4: `PING <port>`, `VOTE <term> <port>`, `LEAD <term> <port>`,
  `VIEW <view_id> <port,...>`, `LEADER`; cevaplar `PONG`, `VOTE_OK/VOTE_NO <term>`, `OK <term>`,
  `ERR STALE <sayı>`, `LEADER <term> <port>` / `LEADER NONE <term>`. `Request`'e en sona üç alan
  eklendi (`term`, `view_id`, `members`); eski çağrılar değişmeden çalışıyor. Her mesaj için
  `format_*` ve cevaplar için `parse_*` fonksiyonları.
- `common/config.py`: `load_shard_config` artık `"self_healing"` döndürüyor (yoksa `False`).
  `servers_level5.json` = Level 4 dosyası + `"self_healing": true`.
- `docs/protokol.md` 1.4 (başlık, hata kodu tablosu, değişiklik geçmişi, yeni bölüm).
- Testler: `test_protocol.py` +37 (58 → 95), `test_config.py` +10 (53 → 63). Toplam 419 → 467, hepsi geçiyor.

**Kararlar**
- *Bu mesajlarda value yok, bu yüzden katı bölme:* `split(" ")` ve parça sayısı tam olmalı. Fazla
  argüman, çift boşluk, sondaki boşluk geçersiz (`SYNC` ile aynı katılık). Hata kodu her zaman
  `ERR UNKNOWN`: bunlar client komutu değil, yanlış biçim bir programlama hatası.
- *term ve view_id ≥ 1:* başlangıç değerleri 0, ama hiçbir zaman gönderilmez (aday term'ini artırır,
  leader yeni bir view_id üretir). Böylece sayılar `seq` ile aynı fonksiyonla (`_parse_positive_int`)
  okunuyor, yeni bir kural yok. Tek istisna `LEADER` cevabı: seçimden önce sorulursa term 0 olabilir.
- *`ERR STALE` her zaman bir sayıyla:* cevabı verenin güncel term'i ya da view_id'si. Eski leader
  bu sayıyı görüp geride kaldığını anlar (Raft'ta daha büyük term'i gören leader'ın follower'a dönmesi).
  Plan taslağında VIEW için sayısız `ERR STALE` vardı; iki kullanımı aynı biçimde tutmak için sayı eklendi.
- *Oylarda `VOTE_OK/VOTE_NO`, taslaktaki `GRANT/DENY` yerine:* cevap term taşımak zorunda (aday daha
  büyük bir term görürse adaylıktan vazgeçer), ve `VOTE` ile başlaması isteği ve cevabı yan yana okunur kılar.
- *Bozuk bir VOTE cevabı asla oy sayılmaz:* `parse_vote_reply` tam eşleşme değilse `None` döndürüyor;
  aday `None`'u "oy yok" saymalı. Yanlışlıkla sayılan tek bir oy, aynı term'de iki leader demek olurdu.
- *Üye listesinde aynı port iki kez geçersiz:* bir sunucu bir view'da iki kez olamaz; ring'de de
  aynı düğüm iki kez `ValueError` veriyor (Öğrenci1, 21.11). Sıra korunuyor, sıralamak alanın işi.
- *`self_healing` yalnızca gerçek bir JSON bool:* `1` ve `"true"` reddediliyor (Level 2'deki `bool`
  port tuzağının tersi). `replicas` < 2 ile `true` reddediliyor: tek kopyada onarılacak bir şey yok.

**Doğrulama**
- Mutasyon denemesi: 9 bilerek bozulmuş sürümün hepsini testler yakaladı (protokol 7: aynı üye iki
  kez, term 0, PING'de fazla argüman, bozuk VOTE cevabı oy sayılıyor, view'da port üst sınırı yok,
  LEADER'a argüman, LEADER NONE biçimi; config 2: `self_healing: 1`, tek kopyayla `true`).
- Level 4 sunucusu (Öğrenci1'in kancası yokken) 1.4 mesajlarının hepsine `ERR UNKNOWN` diyor
  (elle denendi). Yani yeni mesajlar eski bir kümeye zarar vermiyor.

**Sırada (Öğrenci2, Aşama A devam)**
- `server/election.py` ve `tests/test_election.py` (ağsız; üç `Election` nesnesi, mesajlar fonksiyon
  çağrısıyla iletilecek).
- Bu dal main'e girince Öğrenci1 (kancalar) ve Öğrenci3 (`repair.py`) yeni sabitleri kullanabilir.

## 2026-12-05 (Öğrenci2, Level 5 Aşama A: `server/election.py`)

**Yapılanlar (dal `level5-election`)**
- `server/election.py`: Raft'ın yalnızca seçim kısmı. Durumlar follower / candidate / leader;
  `term`; term başına en fazla bir oy; çoğunluk (3 sunucuda 2); leader 500 ms'de bir `LEAD`;
  daha büyük term gören herkes follower olur. Arayüz plan 3.5'teki gibi: `handle(req)` (VOTE, LEAD,
  LEADER), `is_leader()`, `leader()`, `term()`, `start()` / `stop()`, `on_leader_change(port, term)`.
- `tests/test_election.py`: 29 test. Toplam 467 → 496, hepsi geçiyor.

**Kararlar**
- *Zaman ve ağ dışarıdan verilir:* `tick(now)` "şu an saat şu" der; `send(peer, line)` mesajı taşır.
  `start()` bunları gerçek saat ve TCP ile kullanıyor; testler sahte saat ve sahte ağla (`Sim`).
  Böylece 100 rastgele senaryo 1 sn'nin altında ve her seferinde aynı sonuçla çalışıyor.
- *Kilit, ağ beklenirken tutulmuyor:* iki aday aynı anda birbirine VOTE gönderirse ikisi de karşı
  tarafın isteğini cevaplayabilmeli. Bedeli: oylar dönünce "hâlâ aynı term'in adayı mıyım?" diye
  yeniden bakmak gerekiyor (aradaki LEAD'i kaçırmamak için; bunun için ayrı bir test var).
- *Oy verince seçim süresi sıfırlanıyor* (Raft'taki gibi): yoksa oy veren follower, adayın ilk
  LEAD'inden önce kendisi aday olup seçimi bozabiliyor.
- *"Check quorum" (Raft'tan küçük bir ek):* leader en uzun seçim süresi (3 sn) boyunca çoğunluktan
  LEAD onayı alamazsa kendiliğinden follower olur. Ağdan kopmuş eski bir leader böylece sonsuza kadar
  "leader'ım" demiyor; Öğrenci3'ün `propose` çağrısı da yalnızca çoğunluğu gören bir leader'dan gelir.
- *Yeni bağlantı her mesajda* (`tcp_send`, 0,3 sn zaman aşımı): seçim mesajları seyrek; bağlantı
  tutmanın getirisi yok, kopmuş bağlantıyı yönetmenin karmaşıklığı var.
- *Bilerek yok:* log replikasyonu, oy verirken log karşılaştırması, term'in diske yazılması (yeniden
  başlayan sunucu term 0'dan başlar ve ilk LEAD ile öğrenir).

**Doğrulama**
- Güvenlik: 100 rastgele senaryoda (sık leader düşmesi ve geri dönmesi, kısa süreler) aynı term'de
  iki leader **hiç** görülmedi; üçü aynı anda aday olunca da (en kötü durum) aynı sonuç.
- Mutasyon denemesi: 11 bilerek bozulmuş sürümün hepsi yakalandı (term başına iki oy, çoğunluk 1,
  eski term'e oy, eski LEAD kabulü, term artmıyor, büyük term yok sayılıyor, oy dönünce durum
  kontrolü yok, check quorum yok, heartbeat yok, oy verince süre sıfırlanmıyor, eski term'li
  VOTE_OK sayılıyor). İlk denemede 3'ü yakalanmadı; onlar için hedefli testler eklendi.
- Gerçek TCP ile bir test: 3 küçük sunucu, seçim, leader durdurulunca yeniden seçim.

**Ölçüm için çevrimdışı tahmin** (sahte saat, 200 senaryo, plandaki değerler 1,5–3 sn / 0,5 sn):
leader düştükten sonra yeni leader **medyan 1,66 sn** (en az 1,27, en çok 2,75). Neden 1,5'in
altında olabiliyor: follower'ların sayacı leader'ın SON LEAD'inden başlıyor, düşme ondan en fazla
0,5 sn sonra. İlk seçimde 200 senaryonun hiçbirinde ikinci tur gerekmedi (split vote yok).
Gerçek ölçüm (`measure_election.py`, Aşama B) buna ağ gecikmesi kadar eklemeli.

**Sırada (Öğrenci2, Aşama B):** Öğrenci1'in kancası gelince client'ta `LEADER`,
`tests/measure_election.py`, `scripts/demo_level5.py`.



## 2026-12-05 (Öğrenci1, Level 5: heartbeat ve sunucu kancaları, Aşama A + ölçüm)

Hedef: Level 4'te bir sunucu çökünce sistem bunu fark etmiyor. Level 5'in ilk parçası arıza tespiti (heartbeat). Bunun yanında `server.py`'de üç modülü (heartbeat, seçim, view) birbirine bağlayan kancalar kuruldu. İş 04.12'de, protokol 1.4 ve seçim henüz yokken geçici yedeklerle başladı. 05.12'de Öğrenci2'nin protokol 1.4'ü ve `election.py`'si main'e girince yedekler kaldırıldı ve kod doğrudan onların üzerine kuruldu (aşağıda "Öğrenci2'nin işiyle birleştirme").

### server/heartbeat.py: FailureDetector (plan 3.4)
- Her eşe 0,5 sn'de bir `PING <kendi portum>` gönderiyor. Üst üste 3 cevapsız PING gelirse eş "down" sayılıyor, tek bir `PONG` gelirse yeniden "up" oluyor. `on_change(peer, up)` yalnızca durum **değişince** çağrılıyor.
- **Her eş için ayrı thread.** Tek thread olsaydı, ölü bir eşin 0,3 sn'lik timeout'u diğer eşlerin PING'lerini geciktirirdi. Testte doğrulandı: susan eşin yanında sağlam eşe giden PING'ler yavaşlamıyor.
- **Ritim sabit.** 0,3 sn süren bir PING'den sonra yalnızca 0,2 sn bekleniyor. Yani aralık, iki PING'in başlangıcı arasındaki süre.
- Bağlantı turlar arasında açık kalıyor (Level 1'deki `KVClient` yeniden kullanıldı). Hata olunca kapatılıyor, sonraki tur yeniden bağlanıyor.
- **Bağlanma süresi kısa (0,3 sn).** Windows kapalı bir porta bağlanma denemesini ancak ~2 sn sonra reddediyor. Kısa timeout bunu sınırlıyor.
- **Yalnızca `PONG` başarı sayılıyor.** Level 4 sunucusu PING'e `ERR UNKNOWN` der; bu da kaçırılmış PING sayılıyor, çünkü öyle bir sunucu kendini onarmaya katılmıyor.
- **Başlangıçta bütün eşler "up".** Aksi hâlde açılışta herkes herkesi "down" görür ve leader boşuna view değiştirirdi.
- `on_change` kilidin **dışında** çağrılıyor. Callback'teki bir hata loglanıyor ama heartbeat'i durdurmuyor.
- `last_change` `time.time()` döndürüyor, `monotonic` değil. Ölçüm betiği başka bir süreçte çalışıyor ve iki süreç ancak duvar saatini karşılaştırabilir.

### server/server.py: Level 5 kancaları (plan 3.7, Aşama A)
- **Kanca sahiplik kontrolünden önce çalışıyor.** `PING`, `VOTE`, `LEAD`, `VIEW`, `LEADER` mesajlarının key'i yok. Aynı nedenle SYNCING kontrolünden de önce çalışıyor: toparlanan bir sunucu PING'e cevap vermeseydi diğerlerine ölü görünürdü.
- `PING` → `PONG` doğrudan `server.py`'de cevaplanıyor. `VOTE`/`LEAD`/`LEADER` mesajları `node.election.handle(req)`'e, `VIEW` mesajı `node.views.handle_view(req)`'e gidiyor. `server.py` yalnızca iletiyor, mantık modüllerde.
- **Self-healing kapalıysa hiçbir şey değişmiyor.** PING ve diğerleri Level 4'teki gibi `ERR UNKNOWN` alıyor, PING atılmıyor, seçim yok. Eski 419 testin hepsi değişmeden geçti.
- **`SelfHealing` sınıfı** üç modülü oluşturuyor, bağlıyor, başlatıp durduruyor:
  - Detector bir değişiklik bildirdiğinde, biz leader isek `views.propose(canlı portlar + kendim, term)` çağrılıyor.
  - Election "yeni leader biziz" dediğinde hemen bir kez `propose` çağrılıyor.
- **Geri çağırmalar işi yalnızca bir kuyruğa koyuyor, tek bir worker thread çalıştırıyor.** Böylece PING thread'leri `propose`'un ağ işini beklemiyor ve view önerileri olayların sırasıyla yapılıyor. Başarısız bir `propose` sonrakileri durdurmuyor (testi var).
- **Sahiplik view'a bağlandı:** `node.owners = views.owners`. Bu tek satırla hem `WRONG_NODE` hem de SYNC'in `want` filtresi view'ı izliyor (plan 3.1: "diğerleri SYNC'e doğru want ile cevap verir").
- **`--self-healing` seçeneği** dosyadaki `"self_healing"` alanını geçersiz kılıyor (`--replicas` gibi). Bunu ekledik çünkü `load_shard_config` alanı henüz okumuyor (Öğrenci2) ve ölçüm ile testler beklemeden çalışabilmeli. Self-healing yalnızca `replicas >= 2` ile geçerli; aksi hâlde sunucu çıkış kodu 2 ile başlamıyor.

### Öğrenci2'nin işiyle birleştirme (05.12)
- **Protokol 1.4:** `parse_line` artık PING/VOTE/LEAD/VIEW/LEADER mesajlarını ayrıştırıyor. Benim geçici `parse_request` yedeğim ve `PROTOCOL_14` bayrağı silindi; sabitler (`CMD_PING`, `RESP_PONG`, ...) ve `format_ping` doğrudan `common/protocol.py`'den geliyor.
- **`election.py`:** Arayüz plandaki ile birebir aynı (`Election(my_port, peers, on_leader_change)`, `handle`, `is_leader`, `term`, `start`, `stop`). Bu yüzden `server.py`'de değişen tek şey yer tutucunun (`PendingElection`) silinmesi oldu.
- **Yapılandırma:** `servers_level5.json` içindeki `"self_healing": true` artık okunuyor. Ölçüm betiği ve süreç testi bu alanı kullanıyor. `--self-healing` seçeneği yalnızca dosyayı geçersiz kılmak için duruyor.
- **Self-healing kapalı bir Level 4 sunucusu:** PING artık ayrıştırılıyor, ama kanca kapalı olduğu için istek en sondaki `ERR UNKNOWN`'a düşüyor. Yani davranış Level 4'teki gibi aynı kaldı; testi var.
- **Kalan tek yer tutucu `PendingViews`:** Öğrenci3'ün `repair.py`'si gelince kendiliğinden devreden çıkacak. `_optional` yalnızca dosyanın hiç olmamasını tolere ediyor.

### Uçtan uca deneme (3 gerçek sunucu, `self_healing: true`, 05.12)
- **Açılış:** 2 sn içinde tek bir leader seçildi (5602, term 1); üç sunucu da `LEADER 1 5602` dedi. Leader olan sunucu hemen `propose([5600, 5601, 5602], 1)` çağırdı.
- **Leader 5602 öldürüldü (`kill -9`):**
  - 5600 ve 5601 onu aynı milisaniyede "down" gördü.
  - Aynı saniyede 5601 term 2'de leader oldu.
  - Yeni leader `propose([5600, 5601], 2)` çağırdı.
- **5602 yeniden başlatıldı:** iki sunucu da 5 sn içinde onu "up" gördü ve leader `propose([5600, 5601, 5602], 2)` çağırdı.
- **Öğrenci3 için not:**
  - `propose` aynı üyelik için arka arkaya iki kez çağrılabiliyor. Biri "yeni leader biziz" olayından, biri detector'ın "down" olayından geliyor; ikisi aynı anda oluyor.
  - Üyelik değişmediyse `ViewManager.propose`'un bunu yok sayması (yeni `view_id` üretmemesi) iyi olur.
  - Ayrıca yeniden başlayan bir sunucunun term'i 0. Leader'ın `LEAD`'ini görünce follower oluyor; bunu Öğrenci2'nin seçimi zaten sağlıyor.

### Testler
- `tests/test_heartbeat.py`, 13 test:
  - Sayma kuralları elle: 3 hata → bir kez down; 2 hata + 1 cevap → sayaç sıfırlanıyor; geri gelince bir kez up.
  - Sahte eşlerle: cevap veren eş up kalıyor; susan eş 2–4 aralık içinde down oluyor; kapanıp açılan eş down, sonra up; `ERR UNKNOWN` cevabı kaçırılmış PING sayılıyor; eşler birbirini geciktirmiyor; `stop()` thread'leri bitiriyor.
- `tests/test_server.py`, 14 yeni test:
  - Self-healing kapalıyken her şey Level 4.
  - PING/PONG ve bozuk PING.
  - Mesajların modüllere iletilmesi; kancanın sahiplik ve SYNCING kontrolünden önce çalışması.
  - Sahipliğin view'ı izlemesi; yer tutucuların Level 4 ile aynı davranması.
  - Bağlantılar: leader → propose, follower → yok, yeni leader → bir kez; sıra korunuyor; hata sonrası devam.
  - Gerçek bir `--self-healing` sunucu süreci öldürülünce detector onu "down" görüyor.
  - Hatalı komut satırı birleşimleri.
- Benim işimle toplam 446 test vardı. Öğrenci2'nin işiyle birleştirince 523 test oldu (Linux 46 sn). Zamanlamalı heartbeat testleri 5 tekrarın 5'inde geçti.
- Birleştirmede yer tutucu testi değiştirildi. Artık gerçek `Election` kanca üzerinden cevap veriyor: `LEADER NONE 0` → `VOTE 1 5001` → `VOTE_OK 1`; aynı term'de ikinci oy `VOTE_NO 1`; `LEAD 1 5001` → `OK 1`; ardından `LEADER 1 5001`.
- Bozma denemesi (mutasyon): 16 değişiklikten 15'i yakalandı.
  - Yakalanmayan tek değişiklik, "self-healing kapalıyken de PING'i ayrıştır" idi. Bu eşdeğer bir değişiklik: istek yine en sonda `ERR UNKNOWN` alıyor, dışarıdan bakınca davranış aynı.
  - Bir denemede worker thread ölünce test takılıp kaldı. `wait_idle`'a süre sınırı eklendi, artık takılmak yerine hata veriyor.
- **Ders:** Önce sunucuyu süreç içinde `serve()`'i durdurarak "çökertmeye" çalıştık. Bu yetmedi, çünkü yalnızca dinleyen soket kapanıyor; açık PING bağlantısına cevap verilmeye devam ediyor. Gerçek çökmeyi yalnızca süreci öldürmek (`kill`) taklit ediyor. Test bu yüzden gerçek bir sunucu süreci kullanıyor.

### Ölçüm: tests/measure_detection.py (Linux; Windows'ta tekrarlanacak)
- Düzenek: 3 gerçek sunucu `--self-healing` ile çalışıyor. Bir sunucu öldürülüyor (`kill`). Diğer ikisinin logundaki "down" anı ile öldürme anı arasındaki süre ölçülüyor. 10 tekrarda kurban sırayla değişiyor, her öldürmede iki gözlemci olduğu için 20 değer çıkıyor.
- **Beklenen (bizim hesabımız):** en az 2 × 0,5 = 1,0 sn, en çok 3 × 0,5 + 0,3 = 1,8 sn. Planda ~1,5–2 sn yazıyordu; plan son PING'in timeout'unu her zaman ekliyor. Linux'ta çökmüş bir süreç bağlantıyı **hemen** reddettiği için timeout beklenmiyor.
- **Sonuç (04.12, seçim yokken):** medyan 1,18 sn, en az 1,03, en çok 1,45 sn. 20 değerin hepsi beklenen aralıkta.
- **Sonuç (05.12, gerçek seçim de çalışırken):** medyan 1,29 sn, en az 1,03, en çok 1,47 sn. 20 değerin 20'si aralıkta. Seçim mesajları tespiti yavaşlatmadı.
- **Ölçüm hatası bulundu ve düzeltildi.** İlk sürümde değerler yalnızca ~1,0 ve ~1,5 sn çıkıyordu. Sebep: betik her turdan önce tam 1,0 sn bekliyordu, önceki turu bitiren "up" olayı da bir PING anında oluyordu. Öldürme anı böylece PING ritmine kilitleniyordu. Bekleme rastgele yapıldı (1,0–1,5 sn), değerler aralığa yayıldı.
- **Yanlış alarm:** 300 client 60 sn boyunca sunuculara istek gönderdi (~19.000–20.700 istek/sn, iki ayrı çalıştırmada 1,14 ve 1,24 milyon istek). İki çalıştırmada da hiç "down" görülmedi (0 yanlış alarm).
- **Windows'ta beklenti:** üst sınıra (1,8 sn) daha yakın değerler, çünkü kapalı porta bağlanma reddedilmiyor, 0,3 sn timeout'a takılıyor.

### Rapor notu (Öğrenci1, sonra yazılacak)
- Failure detector kesin değil, bir "şüphe": yavaş bir sunucu ile çökmüş sunucu dışarıdan aynı görünüyor.
- Denge: aralık × kaçırma sayısı küçülürse tespit hızlanır ama yanlış alarm artar. Bizde 0,5 × 3.
- Windows'ta kısa bağlanma süresinin gerekçesi.
- Ölçümdeki faz kilidi hatası (Probleme bölümü için iyi bir örnek).

### Açık (Aşama B)
- **Öğrenci3:** `repair.py` (`ViewManager`). Gelince `PendingViews` silinecek ve gerçek view ile entegrasyon denenecek (view değişince sahiplik, onarım, yeniden katılma).
- **Öğrenci1:**
  - `measure_detection`'ı Windows'ta çalıştırmak.
  - `repair.py` gelince uçtan uca deneme ve `server.py`'deki son `TODO(Level 5)`.
  - Rapor notu.


  ### Ölçüm, Windows (05.12, Windows 11, Python 3.11.9, seçim de çalışırken)
- Tespit süresi: medyan 1,58 sn, en az 1,37, en çok 1,84 sn (20 değer). Linux'tan ~0,3 sn yavaş: Windows kapalı bir porta bağlanmayı hemen reddetmiyor, her kaçan PING 0,3 sn'lik timeout'u bekliyor. Bu yüzden değerler hesapladığımız üst sınıra (1,8 sn) yakın; plandaki "~1,5–2 sn" tahmini de bu davranışa karşılık geliyor. 1,84 sn sınırı 0,04 sn aşıyor (thread zamanlaması); betiğin 0,2 sn'lik payı içinde.
- Yanlış alarm: 300 client, 60 sn, ~25.000 istek/sn (toplam 1,51 milyon), hiç başarısız istek yok, 0 yanlış alarm.
- Rapor için: Linux ve Windows değerleri yan yana bir tabloda; fark, Windows'ta 0,3 sn'lik bağlanma timeout'unun neden gerekli olduğunu da gösteriyor (timeout olmasa Windows'un ~2 sn'lik reddi her kaçan PING'i uzatırdı).

## 2026-12-06 (Öğrenci3, Level 5: view, onarım, geri katılma, kaos testi, ölçümler)

### server/repair.py: ViewManager (plan 3.6)
- **Arayüz plandaki ile birebir aynı:** `ViewManager(node, my_port, all_ports, mode, vnodes, replicator)`, `owners`, `handle_view`, `propose`, `repair_push`, `rejoin`, `view`. `server.py`'ye dokunmadım: `_optional` yeni modülü kendiliğinden buluyor, `PendingViews` artık devrede değil.
- **Sahiplik view'a göre:** `make_owners(mode, view'daki sunucular, min(N, len(view)), vnodes)`. Tam view'da (başlangıç ve geri katılmadan sonra) Level 4'ün kendi `node.owners` fonksiyonu aynen kullanılıyor, yani her key Level 4 ve client ile birebir aynı yerde. View'daki sunucu sırası yapılandırma dosyasındaki sıra (modn için önemli).
- **View tek bir tuple olarak değişiyor:** `(view_id, üyeler, owners_fn)` kilit altında yenisiyle değiştiriliyor. `owners()` kilitsiz okuyor: tek attribute okuması CPython'da atomik ve tuple hiç değişmiyor; okuyan ya eski ya yeni view'ı görür, karışığını değil.
- **`handle_view`:** eski id → `ERR STALE <güncel id>`; aynı id + aynı üyeler → `OK` (leader iki kez gönderdi); aynı id + farklı üyeler → `ERR STALE`; dosyada olmayan port → `ERR UNKNOWN`; daha yeni id → uygula, onarımı başlat.
- **`propose`:** üyeler değişmediyse hiçbir şey göndermiyor (Öğrenci1'in notu: aynı üyelikle arka arkaya iki çağrı geliyor). Tek istisna: **yeni bir leader** (view_id'deki term'den büyük term) aynı üyeleri bir kez yeni id ile duyuruyor, son VIEW'u kaçırmış bir sunucu olursa yakalasın. Başlangıç view'ı (id 0) hiç duyurulmuyor. `view_id = max(term × 1000, eski id) + 1`, yani sadece artıyor. Gönderme sırası: önce eski üyeler, en son yeni katılan.
- **Onarım ayrı bir worker thread'inde:** `handle_view` leader'ın VIEW bağlantısında çalışıyor; onarım içeride yapılsaydı leader bir sonraki sunucuya VIEW göndermek için onarımın bitmesini beklerdi.
- **`repair_push`:** kendi deposundaki her key için eski ve yeni view'daki sahipler hesaplanıyor; yalnızca **yeni** sahiplere (önceden sahip değil, kendisi değil) kayıtlı seq ile REPL gidiyor. İki eski sahip aynı key'i gönderirse `apply_replicated` büyük seq'i tutuyor. `ERR FULL` sayılıyor, onarım durmuyor.

### Bulunan sorunlar ve kararlar
- **Yarış: VIEW'u henüz almamış sunucuya REPL.** Leader VIEW'u sırayla gönderiyor. A yeni view'ı alıp hemen B'ye REPL gönderirse, B hâlâ eski view'dadır, `ERR WRONG_NODE` der ve A'nın Replicator'ı B'yi "behind" yapar (sonraki Level 4 yazmaları da B'yi atlar). Çözüm iki parça: (1) onarım 0,2 sn bekledikten sonra başlıyor (`SETTLE`); tek makinede bütün üyeler o sürede view'ı almış oluyor. (2) Yine de başarısız olan REPL'ler, hedef hâlâ view'daysa `mark_alive` + 0,3 sn sonra tekrar deneniyor (en fazla 2 tur). View'dan çıkmış hedefe tekrar denenmiyor.
- **Yeniden başlayan sunucu "dışarıda olduğunu" bilemiyor.** Yeni süreç başlangıç view'ıyla (id 0, herkes, kendisi dahil) açılıyor; gelen tam view'da "önceden de üyeydim" görünüyor ve geri katılma tetiklenmiyordu. Kural: (a) eski view'da yoktum, yenisinde varım → geri katılma; (b) **id hâlâ 0 iken tam view geldi** → geri katılma. (b)'nin gerekçesi: hayatta kalanlar arızadan sonra sunucusuz view'ı almış olur (id > 0). Tam bir view'ı id 0 ile alan, aradaki view'ları kaçırmış, yani yeniden başlamış sunucudur. İlk arızada hayatta kalan (id 0) daha küçük bir view alır → geri katılma yok, verisi zaten onda. Uçtan uca logda doğrulandı: `view 2002 applied: [...] (was 0: [...])` → `rejoin: READY with 55 entries`.
- **Geri katılan sunucu `ready = False`'u hemen alıyor** (`handle_view` içinde, worker'ı beklemeden): çekeceği key'ler için NOT_FOUND demesin.
- **Geri katılmada yalnızca view'daki eşler soruluyor:** view dışındaki sunucu kapalıdır; Windows'ta ona bağlanmak SYNC timeout'una kadar sürebilir.
- **Leader düşünce seçim ve tespit paralel:** yeni leader seçilir seçilmez `propose` ediyor. O anda kendi detector'ı eski leader'ı henüz "down" görmediyse aynı üyeleri yeni term'le duyuruyor (zararsız, onarılacak bir şey yok), tespit gelince ikinci `propose` asıl view'ı getiriyor. Bu yüzden ölçümde view zamanı = max(seçim, tespit).

### Testler
- `tests/test_repair.py`, 31 test (ağsız, sahte replicator):
  - Başlangıç view'ında sahiplik = Level 4 (ring ve modn); view [a, b]'de her key'in sahipleri a ve b; tek sunucuda tek sahip; yalnızca düşenin key'leri yer değiştiriyor; tam view'a dönünce yine Level 4.
  - `repair_push` yalnızca eksik yeni sahiplere, kendine değil; kayıtlı seq ile; değişiklik yoksa hiç gönderim yok; `ERR FULL` sayılıyor ve her key deneniyor; geri katılana kendi key'leri gidiyor ve `mark_alive` çağrılıyor.
  - Eski/aynı view_id kuralları, depo ve view değişmiyor; bilinmeyen port.
  - Tekrar deneme: ilk REPL düşünce ikinci turda gidiyor; view'dan çıkan hedefe tekrar yok.
  - `propose`: değişiklik yoksa gönderim yok, view_id kuralı, sıra (eski üyeler önce, yeni katılan en son), yeni leader'ın tek seferlik duyurusu, id hiç küçülmüyor, cevap vermeyen üye `propose`'u durdurmuyor.
  - Geri katılma: view'a geri alınan SYNCING iken çekiyor, sonra READY; id 0 + tam view → geri katılma; ilk arızada hayatta kalan → yok; yalnızca view'daki eşlerden; `recover` hata verse de READY'de kalmıyor.
  - `server.execute` ile: VIEW kancası, view dışındaki sunucu `ERR WRONG_NODE <view'daki ilk sahip>`, yeni sahip REPL kabul ediyor.
- `tests/test_self_healing.py`, 7 test (gerçek 3 sunucu, geçici `self_healing: true` dosyası): başlangıçta tek leader + tam view; follower düşünce her key iki kopyada (STATS 120 / 120); leader düşünce yeni leader (büyük term) + onarım; yeniden başlayan sunucu kendi key'lerini veriyor (düştüğü sırada yazılanlar dahil); onarımdan sonra ikinci arızada kayıp yok; **kaos testi** (10 tur rastgele öldür/başlat, turlar arasında 5 yeni key + 5 güncelleme, sonunda her key tam view'daki iki sahibinde de doğru değerle); `self_healing` olmayan dosyada PING yok, onarım yok, sahiplik Level 4.
  - Kaos testinin tohumu `CHAOS_SEED` ile değiştirilebilir; 5, 11 ve 23 ile geçti.
- Tüm testler: **561 test, Linux 88 sn, iki çalıştırmada da OK.**
- Test sırasında bulunan hata (testte): leader öldürüldükten hemen sonra hayatta kalanlar birkaç yüz ms boyunca hâlâ ölü leader'ı söylüyor. "Yeni leader" beklenirken artık yalnızca canlı bir sunucu leader sayılıyor.

### Ölçüm: tests/measure_repair.py (Linux ve Windows)
- Düzenek: 3 sunucu, 200 key. Bir sunucu öldürülüyor; "iki kopya" dışarıdan ölçülüyor: düşenin key'lerinin **hepsi** iki hayatta kalandan da `VALUE` ile okunuyor. GET kullanılıyor, STATS değil: temizlik olmadığı için (bölüm 9) geri katılmadan sonra hayatta kalanlar zaten 200 key tutuyor olabilir; GET yalnızca key hem depoda hem de güncel view'da sahibiyse `VALUE` döndürüyor. Ara adımlar (tespit, seçim, view, onarım bitti) sunucu loglarından.
- Sonuç (06.12, Linux, 2 × 5 tekrar + 2 tekrarlık deneme):
  - **Leader olmayan düşünce:** tespit ~1,0–1,35 sn, view tespitle aynı ms, iki kopya medyan ~1,5 sn (1,28–1,66). Beklenen 1,5–2,5 sn: alt sınırda, çünkü Linux kapalı porta bağlanmayı hemen reddediyor (Öğrenci1'in tespit ölçümüyle aynı neden).
  - **Leader düşünce:** yeni leader ~1,2–2,2 sn, iki kopya medyan ~1,7 sn (1,56–2,40). Beklenen 3–5 sn'den **belirgin hızlı.** Plan seçim ve tespiti art arda saymıştı; gerçekte ikisi aynı anda işliyor (seçim süresi son LEAD'den, tespit son PONG'dan sayılıyor) ve yeni leader seçilir seçilmez `propose` ediyor. Doğru tahmin: max(seçim, tespit) + 0,2 sn bekleme + onarım.
  - Onarımın kendisi (REPL'ler) ~120–150 key için 3–6 ms; süreyi tespit/seçim ve 0,2 sn'lik bekleme belirliyor.
- **Kapasite (300 key, bir follower öldürüldü):** iki hayatta kalan da `STATS 256`'da durdu; 212 key iki kopyada, **88 key tek kopyada** (her biri 44 key'i reddetti, kümeler ayrık); onarımda 88 REPL `ERR FULL` aldı. Beklenen tam olarak buydu: 300 − 256 = 44 sunucu başına.
- **Windows 11 (06.12, 2 × 10 tekrar, `docs/messung_selbstheilung.csv`, `abb_selbstheilung`):**

  | Ne düştü | Tespit | Yeni leader | View | İki kopya (medyan, min–max) | Linux iki kopya |
  |---|---|---|---|---|---|
  | Leader olmayan | 1,53 sn | – | 1,53 sn | **1,81 sn** (1,57–2,08) | ~1,5 sn |
  | Leader | 1,52 sn | 2,09 sn | 2,13 sn | **2,40 sn** (2,13–2,74) | ~1,7 sn |

  - 20 tekrarın 20'si de onarıldı. Leader olmayan için beklenen 1,5–2,5 sn'nin içinde; leader için yine beklenen
    3–5 sn'den belirgin hızlı (aynı neden: tespit ve seçim aynı anda işliyor).
  - Windows Linux'tan ~0,3–0,7 sn yavaş: kapalı porta giden her PING/VOTE 0,3 sn'lik zaman aşımını dolduruyor
    (Linux hemen reddediyor). `measure_election` ile tutarlı (Windows seçim medyanı 2,05 sn ↔ burada 2,09 sn).
  - View'dan iki kopyaya ~0,25 sn: 0,2 sn bekleme + onarım (REPL'ler ms düzeyinde).
  - Tek sapma, leader tekrar 8: yeni leader 1,49 sn'de ama view 2,50 sn'de (~1 sn geç); diğer 19 tekrarda view
    seçimle/tespitle aynı ms. Muhtemel neden: yeni leader seçildiğinde ölü sunucuyu henüz "düştü" saymamıştı
    (tespit 1,44 sn, seçimle neredeyse aynı an), view bir sonraki değişiklik turunda geldi. Sonuç doğru, yalnızca geç.
  - Kapasite (300 key): Linux'la **aynı** sonuç — iki sunucu `STATS 256`, 212 key iki kopyada, 88 tek kopyada,
    88 REPL `ERR FULL` (114 uygulandı). Deterministik, platformdan bağımsız.

### Windows'ta ilk çalıştırma (06.12)
- 561 testten yalnızca kaos testi bir kez düştü: 71 kopya eksikti, hepsi tek sunucuda (≈ ilk yeniden başlatma turundaki ~107 key'in 2/3'ü). Tahmin: geri katılan sunucu SYNCING'de kaldı ya da key'lerini alamadı; kesin neden görülemedi.
- Önlem: `_change_task`'te geri katılma artık `finally` içinde; onarım sırasında bir hata olsa da sunucu çekip READY oluyor (önceden sonsuza kadar `ERR SYNCING` diyebilirdi).
- Test artık sunucu loglarını dosyaya yazıyor; başarısız olursa her sunucunun ilgili log satırlarını ve eksik sunucunun GET cevabını gösteriyor.
- Sonra Windows'ta kaos testi 3/3 geçti. Hata bir daha görülürse mesajdaki loglar nedeni gösterecek.

### Açık / başkaları için notlar
- **Öğrenci1:** `server.py`'deki `PendingViews` ve `TODO(Level 5)` artık silinebilir (yalnızca `tests/test_server.py` onu açıkça kullanıyor).
- **Öğrenci1 (bilinen pencere):** yeniden başlayan sunucunun açılış toparlanması (Level 4 `on_ready`) 0 kayıt alıyor, çünkü diğerleri onu henüz view'a almadı; sonra `ready = True` oluyor ve VIEW gelene kadar (Linux'ta ~0,2–0,7 sn) kendi key'leri için NOT_FOUND diyebilir. VIEW gelince SYNCING'e geçip doğru veriyi çekiyor. Kesin çözüm `on_ready`'de olurdu (self-healing'de ilk VIEW'u ya da leader'ın onayını beklemek), ama ilk açılışta hiç VIEW gelmediği için basit değil; rapora "bilinen sınır" olarak yazılabilir.
- **Ortak iş (bölüm 9, temizlik):** geri katılmadan sonra eski sahipler key'leri silmiyor; STATS toplamı 2 × key'den büyük kalıyor. Ayrıca bu eski kopyalar sonradan tekrar sahip olunduğunda (başka bir arızada), yeni sahipten gelen REPL'e kadar kısa süre eski değeri döndürebilir.
- **Level 4'ten kalan:** Replicator bir hedefi "behind" yapınca o hedefin sahibi olmaya devam ettiği key'lere yapılan yazmalar ona gitmiyor; onarım yalnızca sahipliği değişen key'leri gönderiyor. Tekrar deneme bu durumu daraltıyor ama kapatmıyor.
- ~~**Windows'ta (Aşama C):** `measure_repair --csv` + `plot_figures`~~ → yapıldı (06.12, yukarıdaki tablo).

### Rapor notu (Öğrenci3)
- Evaluation (5): Level 4'te arızadan sonra key'ler süresiz tek kopyada kalıyordu (ikinci arıza = kayıp); Level 5'te ~1,5–2,5 sn içinde iki kopya, kaos testinde kayıp yok. Bedeli: arıza sırasında kapasite 256 key (ölçüldü: 300 key'de 88'i tek kopyada), sürekli PING/LEAD trafiği.
- Tahmin ile ölçüm farkı (leader düşünce 3–5 sn yerine ~1,7 sn) iyi bir "önce tahmin, sonra ölçüm" örneği: hata hesapta (paralel olayları seri saymak), sistemde değil.
- Tasarım: merkezi onarım listesi yok; her sunucu kendi deposunu iter, tekrarlar seq sayesinde zararsız (idempotent).

## 2026-12-06 (Öğrenci2, Level 5 Aşama B: client `LEADER`, seçim ölçümü, demo)

**Yapılanlar (dal `level5-election`)**
- `client/client.py`: `LEADER` komutu.
  - `ShardedClient.leaders()`: her sunucuya `LEADER` sorulur → `{node_id: (term, leader_port | None) | None}`
    (yapılandırma sırasıyla; `None` = ulaşılamadı ya da cevap LEADER biçiminde değil, ör. Level 4'ün `ERR UNKNOWN`'u).
  - `send_command("LEADER")`: tek satır, **en büyük term'i bilen sunucuların** gördüğü leader
    (`summarize_leaders`); o term'de kimse leader bilmiyorsa `LEADER NONE <term>`; hiç cevap yoksa `KVError`.
  - Tek komut (`--cluster ... LEADER`) ve shell'de özet + sunucu başına satır (`format_leader_report`);
    hiç cevap yoksa çıkış kodu 2. Tek sunucuya (`--port`) `LEADER` aynen gider, cevap aynen döner.
- `tests/measure_election.py` (yeni): tahmin (gerçek `Election` + `test_election.Sim`, 200 senaryo) ve
  gerçek 3 sunuculu kümede ölçüm (leader'ı rastgele bir anda öldür, hayatta kalanlara 20 ms'de bir
  `LEADER` sor; bütün cevaplarda aynı term'de iki leader var mı?).
- `scripts/demo_level5.py` (yeni): 200 key → leader'ı (ya da `--stop follower` ile bir follower'ı)
  durdur → yeni leader, her key iki hayatta kalanda da → kapalıyken 10 key yaz → geri başlat, kendi
  key'lerini ve 10 yeni key'i kendisi veriyor, üçü aynı leader'ı söylüyor. Kendi sonuçlarını kontrol
  ediyor (`demo_level4` gibi), bir kontrol tutmazsa çıkış kodu 1.
- `README.md`: Level 5 bölümü (çalıştırma, bilinmesi gerekenler); Level 2 bölümündeki "yeni primary
  Level 5'te gelecek" cümlesi düzeltildi (Level 5 Level 2 kümesine değil, sharding kümesine ait).
- `docs/protokol.md` 1.4: Öğrenci1 ve Öğrenci3'ün uygulamasından gelen kurallar eklendi (L5 mesajları
  sahiplik ve `ERR SYNCING`'den önce; `VIEW` cevapları, aynı id + aynı üyeler `OK`, bilinmeyen port
  `ERR UNKNOWN`; `view_id` kuralı; client'ta `LEADER` özeti).
- Testler: `test_client_routing.py` +14 (86 → 100): `TestShardedLeader` (11) ve `TestLeaderCommandLine` (3).
  Toplam 561 → 575, hepsi geçiyor (Linux); Windows bulgusundan sonra +2 (aşağıda) → 577.

**Kararlar**
- *Özet kuralı "en büyük term":* leader öldükten hemen sonra hayatta kalanlardan biri birkaç yüz ms
  eski leader'ı (eski term'le) söylemeye devam ediyor. Raft'ta daha büyük term her zaman daha yeni bilgi
  ve aynı term'de iki leader olamaz; bu yüzden en büyük term'in leader'ı tek ve doğru. O term'i bilen
  ama leader bilmeyen varsa (seçim sürüyor) eski term'in leader'ı DÖNDÜRÜLMEZ, `LEADER NONE` döner.
- *Hiç cevap yoksa hata, tahmin yok:* `STATS`'taki kuralla aynı (eksik bir toplam veri kaybı gibi görünürdü;
  uydurulmuş bir leader da yanıltıcı olurdu).
- *Demo GET'i hayatta kalanlara DOĞRUDAN soruyor:* client'ın failover'ı her key'i zaten okurdu; "iki
  kopyada" ancak iki sunucunun da `VALUE` demesiyle gösterilebilir (Öğrenci3'ün ölçümüyle aynı yöntem).

**Doğrulama**
- Mutasyon denemesi (client): 6 bozulmuş sürümün hepsi yakalandı (en küçük term, eski term'in leader'ı,
  hiç cevap yokken hata yok, LEADER yalnızca ilk sunucuya, kapalı sunucu istisna fırlatıyor, çıkış kodu hep 0).
- Gerçek kümede: `--cluster servers_level5.json LEADER` → `LEADER 1 5001` + üç satır.
- Demo (Linux, 06.12): leader 5000 durduruldu → yeni leader 1,99 sn'de (term 2); 136 key'in hepsi
  2,43 sn'de iki hayatta kalanda; `STATS` 200 / 200; geri başlatılan sunucu 136 eski + 10 yeni key'ini
  kendisi verdi; son durumda `STATS` 146 / 210 / 210 (temizlik yok). `--stop follower` ile de bütün
  kontroller geçti.

**Ölçüm: leader seçim süresi** (Linux, 06.12, `measure_election --seed 1`, 10 tekrar)

| | Medyan | En az | En çok | n |
|---|---|---|---|---|
| Tahmin (Sim, gerçek `Election` kodu) | 1,69 sn | 1,04 | 2,77 | 200 |
| Ölçüm (gerçek küme) | 1,81 sn | 1,20 | 2,51 | 10 |

- Ölçüm tahminin ~0,1 sn üstünde: ağ ve süreçler arası gecikme + 20 ms'lik yoklama + yeni leader'ın
  LEAD'inin ikinci sunucuya ulaşması. Aralık tutuyor (1,0–3,0 sn).
- Term atlaması > 1 (ilk tur sonuçsuz, split vote): 0/10.
- Seçim güvenliği: 2.396 `LEADER` cevabı, 11 farklı term; aynı term'de iki leader **hiç** görülmedi.
- Öğrenci3'ün `measure_repair` ölçümüyle tutarlı (orada yeni leader ~1,2–2,2 sn, loglardan).

**Windows'ta ilk çalıştırma (06.12) ve iki düzeltme**

*1. Demo, yazmadan önce `ERR SYNCING` aldı.* Windows'ta leader açılıştan hemen sonra (0,0 sn) bilindi,
ama sunucular açılış toparlanmasını (Level 4, `recover_from_peers`) henüz bitirmemişti: henüz açılmamış
bir eşe bağlanmak Windows'ta zaman aşımına kadar sürüyor. İlk `SET` → "iki kopya da `ERR SYNCING`".
Linux'ta seçim (~1,5 sn) toparlanmadan uzun sürdüğü için görülmemişti. Düzeltme: demo yazmadan önce
üç sunucu için `wait_synced` bekliyor (yeni kontrol satırı). Sistem hatası değil, demonun bir varsayımıydı.

*2. Bir tekrarda iki tur split vote: yeni leader 6,5 sn (term 10 → 13).* Windows ölçümünün 10.
tekrarında. Sebep: `election.py` VOTE'ları eşlere **sırayla** gönderiyordu. Ölü leader listede önce
gelince, canlı eşe giden VOTE, ölüye bağlanma denemesinin 0,3 sn'lik zaman aşımını bekliyordu (Linux'ta
kapalı port anında reddedildiği için bu bekleme yoktu). Bu 0,3 sn içinde diğer follower'ın süresi de
dolup aday oluyor, ikisi de yalnızca kendine oy veriyor → çoğunluk yok → rastgele süreyle yeniden.
Düzeltme: `_broadcast` VOTE ve LEAD'i eşlere **paralel** gönderiyor (eş başına bir thread); kapalı bir
eş artık diğerine giden mesajı geciktirmiyor. Yeni sınıf `TestParalelGonderim` (2 test): ölü eş 0,3 sn
bekletirken canlı eşe giden VOTE ve LEAD < 0,1 sn'de çıkıyor. Mutasyon: gönderim yeniden sıralı yapılınca
iki test de kırmızı. Rapor için: Level 4'teki "Windows bağlantı reddini geciktiriyor" etkisinin üçüncü
görünüşü (Level 2: test süresi, Level 4: çöküş sonrası ilk yazma, Level 5: split vote olasılığı).

**Ölçüm: leader seçim süresi** (`measure_election`, 10 tekrar; tahmin 200 senaryo: medyan 1,69 sn, 1,04–2,77)

| Ortam | Medyan | En az | En çok | Split vote | Aynı term'de iki leader |
|---|---|---|---|---|---|
| Linux, ilk sürüm (sıralı gönderim) | 1,81 sn | 1,20 | 2,51 | 0/10 | yok (2.396 cevap) |
| Windows 11, ilk sürüm (sıralı gönderim) | 1,98 sn | 1,65 | **6,50** | **1/10** (term +3) | yok (1.487 cevap) |
| Linux, paralel gönderim | 1,63 sn | 1,14 | 2,07 | 0/10 | yok (2.371 cevap) |
| **Windows 11, paralel gönderim** | **2,05 sn** | 1,65 | 2,54 | **0/10** | yok (1.177 cevap) |

- Paralel gönderimle Windows'ta 10 tekrarın hepsi 1,65–2,54 sn, split vote yok: düzeltme işe yaradı.
- Windows'un medyanı tahminin ~0,35 sn üstünde (Linux ~0 / +0,1). Açıklama: oylar paralel gidiyor ama aday
  ancak BÜTÜN cevaplar gelince (ölü eşe bağlanma denemesi dahil) sayıyor ve leader olduğunu ilan ediyor;
  Windows'ta ölü eş 0,3 sn'lik zaman aşımını dolduruyor. Tahmin + 0,3 sn ≈ 2,0 sn = ölçüm. Olası iyileştirme
  (yapılmadı): çoğunluk oyu gelir gelmez leader olmak, kalan cevapları beklememek.
- Demo (Linux, paralel gönderim, 06.12): yeni leader 2,61 sn, 136 key 2,89 sn'de iki kopyada, bütün
  kontroller geçti.
- Demo (Windows 11, paralel gönderim, 06.12): **bütün kontroller geçti.** Açılışta leader 0,1 sn'de, üç sunucu
  da toparlanmayı bitirdi (ERR SYNCING yok), 200/200 SET, 400 kayıt (136/126/138). Leader 5000 durdu:
  yeni leader 5002, term 2, **4,11 sn**; kaybolan kopyası olan 136 key **6,93 sn**'de iki canlı sunucuda
  (5001: 200, 5002: 200). Kapalıyken 10 yeni key yazıldı; 5000 geri gelince 136 eski + 10 yeni key'i
  kendisi cevapladı, üçü de "term 2, leader 5002" dedi. Son STATS 566 (146/210/210; fazla kopyalar
  temizlenmiyor, plan madde 9).
- Demo'daki 4,11 sn ile `measure_election`'ın 2,05 sn'si neden farklı: demo leader'ı `client.leaders()`
  ile soruyor, bu da üç sunucuya SIRAYLA bağlanıyor, ölü 5000'e de. Windows'ta kapalı porta bağlanmak
  ~2 sn sürdüğü için demo her ~2 sn'de bir bakabiliyor; süre bu ızgaraya yuvarlanıyor (Linux'ta 2,61 sn).
  Seçim süresinin sayısı olarak rapora `measure_election` yazılmalı (20 ms'de bir yalnız canlılara soruyor);
  demo yalnızca "çalışıyor mu" gösterir. Onarım süresi (6,93 sn) de aynı gecikmeyi içeriyor.

**Sırada (Öğrenci2, Aşama C)**
- ~~Windows'ta düzeltilmiş sürümle `measure_election` ve `demo_level5`~~ → yapıldı (06.12, yukarıda).
  Rapor 5.x için Linux ve Windows yan yana.
- Rapor notu: Raft'ın seçim kısmı, "en büyük term" kuralı (client'ta), tahmin ile ölçümün karşılaştırması
  (yine "önce tahmin, sonra ölçüm"; bu sefer tahmin gerçek seçim kodunu sahte saatle çalıştırarak yapıldı).

**Level 5 kapanış (06.12)**
- `level5-election` main'e alındı (paralel VOTE/LEAD, demo düzeltmesi, Windows ölçümleri). `v4` etiketi de kondu.
- main'de Windows 11'de tam test turu: **577 test, 504 sn, OK.** Aradaki "marked behind", "VIEW ... None",
  "not a known peer" satırları hata değil: testlerin bilerek ulaşılamaz/dolu sunucu kurduğu durumların logları.
- README.md baştan yazıldı, **Almanca** (rapor ve teslim dili; önceden Level 1–2 Almanca, Level 3–5 Türkçeydi; "Stand: Level 2 in Arbeit"
  gibi eski satırlar vardı). İçerik: beş level'ın özeti tablosu, kısa protokol, her level için çalıştırma
  komutları ve "bilmeniz gerekenler", ölçüm sonuçları tablosu (Level 2–5, Linux/Windows), bütün test ve ölçüm
  komutları, güncel proje yapısı (heartbeat/election/repair/sync/replication/ring dahil), bilinen sınırlar.
- Kalan: ekip onayıyla `v5` etiketi (en geç 09.12), raporun Level 5 bölümleri.

**Kod ve protokol İngilizceye çevrildi (06.12)**
- Bütün Python dosyalarında Türkçe (ve birkaç Almanca) yorum, docstring, log, hata mesajı, `--help` ve
  ekran çıktısı İngilizce yapıldı; ~420 Türkçe/Almanca isim (test adları, sınıflar, yerel değişkenler) İngilizce
  isimlerle değiştirildi (ör. `test_dugum_eklenince_tasinan_key_yeni_dugume_gider` →
  `test_adding_a_node_moves_keys_only_to_it`, `TestGuvenlik` → `TestSafety`, `sunucu_baslat` → `start_server`).
  Davranış değişmedi: Linux'ta 577 test OK; measure_repair / measure_election / load_test / demo kısa denemeleri çalıştı.
- Testlerin kontrol ettiği metinler de birlikte değişti (ör. "ulaşılamıyor" → "not reachable", "EKSİK" → "INCOMPLETE").
- Log satırları İngilizce: "term N: became leader (k votes)" (eski "leader oldum"); `measure_repair` bu satırı
  yeni metinle arıyor. Eski loglarla eski sürüm karşılaştırılmamalı.
- Bilerek DEĞİŞMEYENLER: rapor grafiklerinin Almanca etiketleri (`tests/plot_figures.py`, `scripts/draw_figures.py`)
  ve rapor ekran görüntüsü için Almanca çıktı veren `scripts/demo_rollback.py` (yorumları İngilizce); Unicode
  testlerindeki bilinçli Türkçe karakterli veriler ("şehirçğü", "çğışöü" ...): UTF-8 / karakter sayımı bunlarla sınanıyor.
- Komut satırı: `tests/load_test.py --tekrar` → `--repeat`. `measure_availability` CSV sütunları İngilizce
  (layout, down, predicted, measured, same ...); yüzde biçimi "33,3 %".
- `docs/protokol.md` tamamen İngilizce (içerik aynı, sürüm 1.4; değişiklik geçmişine not düşüldü). Dosya adı değişmedi
  (README ve kod ona bağlantı veriyor).
- `docs/level2_gorevler.md`, `docs/level3_gorevler.md` ve bu dosya (notlar.md) Türkçe kaldı: iç planlama belgeleri.
