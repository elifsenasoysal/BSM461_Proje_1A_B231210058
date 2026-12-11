# Bu sistem nerede kırılır? · Z11 (notun %20'si)

> Sorumlu: C + hepsi (A: stop s3, B: stop kafka, C: tepe yük) · Önerilen uzunluk: en az 2 sayfa
> Girecekler: en az üç kırılma noktası (tetikleyen, belirti, ne yaparız); en az biri denenmiş, kanıtı kanit/kirilma-deneyi.*
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.

Sistemimizi bilerek zorladık: bir parçayı durdurduk, işi yarıda kestik, geç veriyi ve yükü artırdık. Her kırılma noktası için üç soruyu cevapladık: ne tetikler, neye bakınca görürüz, ne yaparız. Beş deney gerçekten yapıldı (✅); kalan satırlar ölçüme ya da hesaba dayanan tartışmadır (📝: ölçümle desteklendi, kırılma senaryosu denenmedi"). Denenmeyen satırlar açıkça işaretlidir.

## 11.1 Özet

*Tablo 11.1 · Bu sistem nerede kırılır?*

| # | Kırılma noktası | Tetikleyen | Belirti: neye bakınca görürüz? | Ne yaparız? | Durum · kanıt |
|---|---|---|---|---|---|
| 1 | Tek S3 düğümü | Toplu iş yazarken depo durur | Uzun kesinti: iş 307 s sessiz bekler, sonra `UnknownHostException`. Kısa kesinti (22 s): **hata yok**, iş 15 s yerine 74 s sürer | Çoğaltmalı depo; iş süresi alarmı | ✅ A · `kanit/kirilma-deneyi-s3-*.txt` |
| 2 | Nesne deposunda atomik yeniden adlandırma yok | Çıplak Parquet yazması yarıda kesilir | Klasör okunamaz ya da **hatasız eksik** okunur (2.992.770 yerine 1.995.099 satır) | Delta tablosu (aynı kesmede bozulmadı) | ✅ A · `kanit/a10-kesme-*.txt` |
| 3 | Watermark geç veriye yetmiyor | Geç veri oranı %15'ten %30'a çıkar | Sayıma girmeyen olay %0,56 → **%1,18**: kartın %1 sınırı aşılır. Spark sayacı `numRowsDroppedByWatermark` | Watermark'ı uzatmak (bellek bedeli) ya da çok geç gelenleri toplu hatta düzeltmek | ✅ B · `kanit/akis-watermark-deneyi.txt` |
| 4 | Akış işinin durum belleği | Yük ve süre: tekrar listesi 28 dk boyunca büyür | Kısa koşularda batch süresi < 1,5 s (kırılma **yok**); durum olay başına 284–348 B büyür. Gerçek ölçekte tepe ~29–35 GB (hesap) | Durumu diskte tutmak (RocksDB), işi birden çok yürütücüye bölmek, watermark'ı kısaltıp düzeltmeyi topluya bırakmak | ✅ C (hız) + 📝 (bellek hesabı) · `kanit/kirilma-deneyi-tepe.txt` |
| 5 | Tek Kafka düğümü, çoğaltma 1 | Akış çalışırken Kafka durur (106 s) | Akış işi ~60 s sonra `TimeoutException` ile **düşer** ve kendiliğinden dönmez. Üretici olayları tamponda tutar (5.168), sonra hepsini teslim eder: kayıp 0. Uyarılar ~150 s gecikir. Disk kaybı denenmedi: tek kopya (`ReplicationFactor: 1`) | 3 düğüm, `replication.factor=3`, `min.insync.replicas=2`; akış işi için otomatik yeniden başlatma ve iş durumu alarmı | ✅ B · `kanit/kirilma-deneyi-kafka.txt`, `kanit/z0_z11_tek_kafka_dugumu.txt` |
| 6 | Olay kimliği yok; tekrarlar | Üretici aynı olayı ikinci kez gönderir; gerçekte yeniden gönderim bayt bayt aynı gelmeyebilir | Akış sorgusunda tekrarlar sayıma girdi (56 ve 69 kayıt). Toplu hatta ayıklanmasa 20 fazla anomali | Her olaya benzersiz kimlik; toplu ve akışta aynı ayıklama tanımı | 📝 A, B · `kanit/a8-denetim.txt`, `kanit/akis-watermark-deneyi.txt`, `kanit/bolum-dengesi.txt` |
| 7 | Yarım işlerin dosyaları birikir | Her düşen ya da kesilen yazma | Tablo klasörü büyür, okunan veri değişmez (46 yetim dosya, 53,3 MB) | Düzenli `VACUUM` | 📝 A |

**Hiçbir satır "kırılmaz" demiyor.** 4. satırda hız deneyi kırılma göstermedi; bu, kırılmanın olmadığı değil, **nerede olmayacağının** (işlemci) ölçüldüğü anlamına gelir. Nerede olacağı (bellek) ölçülen olay başına maliyetle hesaplandı (11.4).

## 11.2 Depolama ve toplu hat (A)

### Kırılma noktaları

| Kırılma noktası | Tetikleyen ne? | Belirtisi ne, neye bakınca görürüz? | Ne yaparız? |
|---|---|---|---|
| **Tek S3 düğümü** (kit: tek SeaweedFS kapsayıcısı) | Depo durur, ağ kopar | Kısa kesintide hata yok, iş yalnız uzuyor (22 s kesinti → yazma 15 s yerine 74 s). Uzun kesintide iş ~5 dk sessizce yeniden deniyor, sonra `UnknownHostException` ile düşüyor. **Denendi** (`kanit/kirilma-deneyi-s3-*.txt`) | Çoğaltmalı depo (yönetilen S3 ya da SeaweedFS'te çoğaltma). İş süresi alarmı: normal sürenin 2 katını geçerse uyar. Düşen işi orkestratörle yeniden başlat; Delta'ya overwrite tekrar edilebilir, yarım iş tabloyu bozmaz |
| **Nesne deposunda atomik yeniden adlandırma yok** | Çıplak Parquet'e yazan iş yarıda kesilir | Klasör okunamıyor ya da **hatasız eksik** okunuyor (2.992.770 yerine 1.995.099 satır, 30 günün 20'si). **Denendi** (`kanit/a10-kesme-parquet*.txt`) | Tablo biçimi: toplu çıktı Delta'da. Aynı kesmede Delta tablosu bozulmadı (`kanit/a10-kesme-delta*.txt`) |
| **Olay kimliği yok** | Yeniden gönderilen olay bayt bayt aynı gelmez (ör. gönderim zamanı eklenir) | Tekrarlar ayıklanmaz, sayımlar şişer. Belirtisi: (sensor_id, olay_zamani) anahtarında birden çok satır (`kanit/a8-denetim.txt`: bugün 5 gerçek çakışma) | Üretici her olaya benzersiz bir kimlik koyar; tekrar o kimlikle ayıklanır (toplu ve akışta aynı tanım) |
| **Yarım işlerin dosyaları birikir** | Her düşen ya da kesilen yazma | Tablo klasörü büyür ama okunan veri değişmez. Deneylerden sonra 46 yetim dosya, 53,3 MB (en son sürümün okuduğu 30 dosyanın yanında) | Düzenli `VACUUM`; saklama süresi, zaman yolculuğunun ne kadar geriye gideceğine göre seçilir |

### Deney 1: toplu iş Delta'ya yazarken depo giderse? (`docker compose stop s3`)

**Ne yaptık?** Toplu işin yazma yolunu (ham JSON → temizle → Delta overwrite, 3 milyon satır) başlattık. İlk veri dosyası depoya yazıldığı anda `docker compose stop s3` çalıştırdık (`is/kirilma_s3.sh`). İki senaryo denedik: depo geri gelmiyor (uzun) ve depo 20 s sonra yeniden başlatılıyor (kısa).

**Ne gördük?**
- *Uzun kesinti:* İş **307 saniye** boyunca hiçbir şey yazmadan bekledi, sonra `TASK_WRITE_FAILED … UnknownHostException: s3: Name or service not known` ile düştü (çıkış kodu 1). Bu süreyi S3A'nın yeniden deneme ayarları belirliyor (`fs.s3a.attempts.maximum=20`, `fs.s3a.retry.limit=7`, `fs.s3a.retry.interval=500ms`). Delta tablosu 1. sürümde ve 2.992.770 satırda kaldı; yarım işin dosyaları yetim kaldı.
- *Kısa kesinti (22,1 s):* İş toparlandı ve tamamlandı; tablo 2. sürüme geçti, satır sayısı doğru. Ama yazma **73,7 s** sürdü, kesintisiz aynı iş 13,6 / 15,9 s sürüyor. İşin çıktısında tek bir hata satırı yok. 22 s'lik kesinti işi ~60 s uzattı, çünkü yeniden denemeler arasındaki bekleme her denemede artıyor.

**Neye bakınca gördük?** İşin çıkış kodu ve süresi, işin hata çıktısı, `DESCRIBE HISTORY` ile tablonun satır sayısı ve günlükte kaydı olmayan dosyaların sayısı.

**Gerçek bir sistemde ne yapardık?**
1. Depoyu tek düğümde tutmazdık.
2. Toplu işin süresini izler, normalin 2 katını geçince uyarı verirdik. Kısa kesinti hiçbir hata satırı bırakmıyor; tek belirtisi süre.
3. Düşen işi orkestratör (ör. Airflow) yeniden başlatırdı. Bu güvenli, çünkü Delta'ya yazma ya bütünüyle oluyor ya hiç olmuyor.
4. Yetim dosyaları düzenli `VACUUM` ile temizlerdik.

## 11.3 Akış hattı: geç veri (B)

Ayrıntı: Bölüm 8.3. Watermark 28 dk sabitken geç veri oranı kart değerinden (%15) iki katına (%30) çıkarıldı. Sayıma girmeyen olay %0,56'dan **%1,18**'e çıktı; kartın kayıp sınırı (%1) aşıldı (`kanit/akis-watermark-deneyi.txt`).

- **Neye bakınca gördük?** Spark'ın `numRowsDroppedByWatermark` sayacı ve Kafka'dan okunan kayıt − çıktıda sayılan olay farkı.
- **Gerçek sistemde ne yapardık?** Kayıp oranını sürekli izleyip eşiğe yaklaşınca uyarmak. Watermark'ı uzatmak kaybı azaltır ama bekletilen durumu (bellek) büyütür (11.4). Ya da watermark'ı tutup çok geç gelen olayları ham veriden toplu hatta yeniden hesaplamak.

## 11.4 Tepe yük ve durum belleği (C)

### Ne yaptık?

Kart, tepe yükü ortalamanın 4 katı olarak veriyor. Akış işinin yük arttıkça geride kalıp kalmadığını ve hangi kaynağın büyüdüğünü ölçtük (`is/kirilma_tepe.py`).

- **Akış işi:** hattın stateful adımlarının aynısı. Kafka `sensorler` → JSON → watermark 28 dk → tekrar ayıklama (bütün alanlar, toplu hatla aynı tanım) → 1 dk pencere × sensör: olay ve anomali sayımı. Çıktı modu `update`, tetikleme 10 s. Çıktı `noop` sink'ine gitti: ölçülen şey işleme ve durum, yazma maliyeti değil.
- **Yük düzeyleri:** 50 olay/s (B'nin deneylerindeki normal yük), 200 (kartın tepe oranı, 4×), 1.000 ve 3.000. Her düzeyde üretici 180 s çalıştı; koşular arasında değişen tek ayar üreticinin hızıydı.
- **Makine:** Lenovo 83LY (i7-13650HX, 32 GB), Windows 11, Docker Desktop (WSL2) 16,6 GB · 20 CPU. Ekipteki öteki ölçümlerle aynı koşulda olsun diye Spark 8 çekirdekle sınırlandı (`local[8]`); sürücü belleği 1 GB (kit varsayılanı).

**Kırılma ölçütü:** Bir batch 10 saniyelik veriyi işler. İşleme süresi 10 s'yi aşarsa iş gelen veriye yetişemez, Kafka'da işlenmeyi bekleyen kayıt (birikme) her batch'te büyür ve uyarı gecikir.

### Ne gördük?

*Tablo 11.2 · Tepe yük deneyi (`kanit/kirilma-deneyi-tepe.txt`, `kanit/kirilma-tepe/ilerleme-*.json`)*

| Hedef (olay/s) | Üreticinin gönderdiği | Batch süresi medyan / en büyük | 10 s'yi aşan batch | Birikme | Tekrar ayıklama durumu (koşu sonu) | Olay başına |
|---|---|---|---|---|---|---|
| 50 | 8.839 olay → 49 olay/s | 0,9 / 1,5 s | 0 / 19 | 0 | 8.677 olay · 2,8 MB | 323 B |
| 200 (4×) | 35.173 → 195 | 0,9 / 1,5 s | 0 / 19 | 0 | 34.567 · 10,5 MB | 304 B |
| 1.000 | 176.526 → 981 | 0,9 / 1,3 s | 0 / 19 | 0 | 173.473 · 49,3 MB | 284 B |
| 3.000 | 528.330 → 2.935 | 0,7 / 1,3 s | 0 / 20 | 0 | 519.045 · 180,7 MB | 348 B |

1. **Hız işi kırmadı.** Yük 60 katına çıktı, batch süresi hiçbir koşuda 1,5 s'yi aşmadı ve hiç birikme olmadı. Kartın tepe oranında (4×) iş rahat. Batch süresini veri miktarı değil her batch'te tekrarlanan sabit işler (Kafka bağlantısı, durumun ve checkpoint'in diske yazılması) belirliyor. Üretici de her düzeyde hedefin %97–98'ine ulaştı; sınır üreticide de çıkmadı.
2. **Büyüyen tek şey durum.** Tekrar ayıklama listesi her koşuda okunan olayların neredeyse tamamını tutuyor, çünkü koşular (3 dk) watermark'tan (28 dk) kısa: hiçbir olay listeden düşmedi. Liste büyüdükçe batch süresi de yavaşça arttı (hiz-200: 13. batch'te 0,4 s → 19. batch'te 0,8 s). Olay başına maliyet dört yük düzeyinde **284–348 B** aralığında kaldı.

**Neye bakınca gördük?** Spark'ın batch başına ilerleme kayıtları: `durationMs.triggerExecution` (işleme süresi), Kafka'daki son ofset − batch'in okuduğu son ofset (birikme), `stateOperators[].numRowsTotal` ve `memoryUsedBytes` (durum). Üreticinin `toplam … olay` satırı.

### Nerede kırılır? (hesap, denenmedi)

Kısa koşular durumun tam boyutuna ulaşmadı. Liste 28 dakika büyüyüp sonra sabitlenir:

| | 28 dk'daki olay | Durum (284–348 B/olay) | Spark sürücüsü 1 GB'a göre |
|---|---|---|---|
| Deneyin en yüksek yükü (3.000 olay/s) | ~5 milyon | ~1,4–1,8 GB | **aşar** |
| Kart ortalaması (15.000 olay/s) | ~25 milyon | ~7–9 GB | aşar |
| Kart tepesi (60.000 olay/s) | ~100 milyon | ~29–35 GB | aşar |

Yani hiz-3000 koşusu 28 dakika sürseydi kitteki iş büyük olasılıkla bellek yetmediği için düşerdi. Bunu denemedik. Sonuç Bölüm 4.5'teki kararla aynı: bu hatta ilk tıkanan kaynak işlemci değil **bellek**.

**Gerçek bir sistemde ne yapardık?**
1. Durumu bellek yerine diskte tutan durum deposu (RocksDB) kullanırdık.
2. İşi birden çok yürütücüye bölerdik; durum `sensor_id`'ye göre paylaşılır (Kafka bölüm sayısı da buna göre).
3. Durum boyutunu (`numRowsTotal`, `memoryUsedBytes`) ve batch süresini izler, süre tetikleme aralığına yaklaşınca uyarırdık.
4. Watermark'ı kısaltıp çok geç gelen olayları ham veriden toplu hatta düzeltirdik; bu, kayıp sınırı ile bellek arasındaki çekişmeyi yeniden kurar (11.3).

**Sınırlar.** Tek makinede ölçüldü. `memoryUsedBytes`, durumun bellekte tutulan eski sürümlerini de içerir; olay başına değer yaklaşıktır. Çıktı yazılmadı (`noop`); gerçek hatta servis deposuna yazma ek yüktür.

## 11.5 Tek Kafka düğümü (B)

**Ne yaptık?** Akış işi (`is/akis_iskelet.py`, S3 ve S4, Delta çıktısı) ve üretici (50 olay/s, 300 s, geç veri kapalı) çalışırken `docker compose stop kafka` ile Kafka durduruldu, ~93 s sonra yeniden başlatıldı. Üreticiye kit ayarları değiştirilmeden bir teslim sayacı eklendi (`is/kirilma_kafka.py`). Makine: B'nin Acer Extensa'sı (Bölüm 8).

**Ne gördük?** (`kanit/kirilma-deneyi-kafka.txt`)

*Tablo 11.3 · Kafka durdurma deneyi*

| Ölçüm | Sonuç |
|---|---|
| Kafka kesintisi (kapsayıcı durdu → istemci yeniden erişti) | 106,1 s |
| Akış işi | Kafka durduktan ~65 s sonra `TimeoutException` (60 s) ile **düştü**; kendiliğinden dönmedi, aynı checkpoint ile **elle** yeniden başlatıldı |
| Üretici | Kesintide 5.168 olayı tamponda tuttu (kuyruk en çok 5.608); 14.685 olayın tamamı teslim edildi, teslim hatası 0. En uzun teslim süresi 115,2 s |
| Sonuç doğruluğu | Ofset zinciri boşluksuz; okunan 14.685 / Kafka aralığı 14.685. S3 ve S4 çıktıları Kafka'dan bağımsız yeniden hesapla birebir aynı (eksik 0, fazla 0) |
| Uyarı gecikmesi | S3 akış kesintisi 149 s, S4 151 s |

**Neye bakınca gördük?** Akış işinin çıkış kodu (1) ve `TimeoutException`; üreticinin broker hata bildirimleri (`_ALL_BROKERS_DOWN`, `_TRANSPORT`) ve teslim boşluğu; checkpoint'teki `offsets/` ve `commits/` dosyaları.

**Neden veri kaybolmadı?** Kesinti (~115 s), üreticinin bir mesajı tamponda tutup yeniden denediği süreden kısaydı ve Kafka'nın diski korundu (`stop`/`start`). Kesinti bu süreyi aşsaydı ya da düğümün diski kaybolsaydı tek kopya olduğu için olaylar kaybolurdu; bunu denemedik.

**Gerçek bir sistemde ne yapardık?**
1. Kafka'yı 3 düğümle, `replication.factor=3` ve `min.insync.replicas=2` ile kurardık: bir düğüm ölünce lider başka düğüme geçer, `acks=all` ile yazma sürer (Bölüm 3, Tablo 3.3).
2. Akış işini kendiliğinden yeniden başlatan bir yönetici (kapsayıcı yeniden başlatma politikası ya da küme yöneticisi) kullanırdık; checkpoint sayesinde iş kaldığı yerden devam eder (denendi).
3. İşin durduğunu ve Kafka'daki birikmenin büyüdüğünü izleyip uyarırdık: bu deneyde uyarılar ~150 s gecikti, kartın 600 s sınırı daha uzun bir kesintide aşılırdı.

**Sınırlar.** Yeniden başlatma elle yapıldı; otomatik yeniden başlatma ve 3 düğümlü Kafka ölçülmedi, yalnız öneridir.
