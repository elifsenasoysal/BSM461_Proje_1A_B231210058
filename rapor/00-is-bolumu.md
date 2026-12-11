# İş bölümü ve çalışma düzeni

**Teslim: 11 Aralık 2026 Cuma 23.59.** Rapor ve sunum PDF'i SABIS'e, kod ve `kanit/` bu depoya. Etiket (`git tag teslim`) en geç Cuma 22.00.

## Roller

Herkes her kararı sunumda savunabilmeli (sorular kişiye yöneltilebilir); aşağıdaki birincil sorumluluktur.

| Rol | Kim | Adımlar | Bileşen (puan) | Dosyalar |
|---|---|---|---|---|
| A · Depolama + toplu hat | Sena | 6, 8, 10 | Z2 (5), Z4 (3), Z5 (10), Z7 (5) + kirli veri sayımı, iki grafik | `is/toplu_is.py`, `analiz/`, `rapor/05`, `rapor/07` |
| B · Akış + servis | _?_ | 7, 9, 11, 12 | Z3 (7), Z6 (4), Z8 (10), Z9 (3) | `is/akis_*.py`, `rapor/06`, `rapor/08`, `rapor/09` |
| C · Ölçek, kalite, kırılma, rapor | _?_ | 3, 4, 5, 13–17 | Z1 (3), Z10 derleme, Z11 (20) tablosu, Z0 (8), README sıfırdan deneme | `rapor/01–04`, `rapor/10–13`, `README.md` |

Ortak:
- Herkes kiti kendi bilgisayarında kurar (Adım 2). Aynı grup kodu aynı veriyi üretir, kimse kimseyi beklemez.
- Z0 (mimari) ve Z11 (kırılma) birlikte yazılır. Kırılma deneyleri: A `docker compose stop s3` (toplu iş yazarken), B `docker compose stop kafka` (akış çalışırken), C tepe yük ve geç veri. C tabloyu derler.
- Sıfırdan çalıştırma denemesini (Adım 17) kodu en az yazan üye yapar.

## Takvim

| Gün | A | B | C |
|---|---|---|---|
| Çar 9 Ara | kurulum, depo, Adım 6 (Parquet, kodek, dosya düzeni, kirli veri sayımı) | kurulum, Adım 7 (bölüm anahtarı, sıcak nokta, tekrar) | kurulum, Adım 3–5 (veri sözlüğü, dört kusur, KVKK, ölçek, mimari taslağı) |
| Per 10 Ara | Adım 8 (toplu iş, explain, Spark UI, performans) ve Adım 10 (Delta) | Adım 11 (akış, watermark deneyi, yeniden başlatma), Adım 9, 12 | Z11 tablosu, kırılma deneyi, rapor iskeleti, kirli veri tablosu |
| Cum 11 Ara | öğlene kadar bütün ölçümler `kanit/` içinde; öğleden sonra rapor bölümleri | aynı | rapor birleştirme, Z0 son hâl, sunum PDF, README sıfırdan deneme, 22.00 etiket + SABIS |

## Kurallar

- **Ölçüm yoksa iddia yok.** Her ölçüm kendi dosyana: `kanit/olcum/olcum-<rol>.csv` (sütunlar: kim, bilesen, ne, kac_kez, sonuc, birim, makine, tarih, not). C sonda `kanit/olcumler.csv` olarak birleştirir. Önce/sonra karşılaştırmaları aynı makinede alınır.
- Herkes yalnız kendi dosyalarını değiştirir; ortak dosyada (README, docker-compose.yml) değişiklik önce grupta söylenir.
- Push'tan önce `git pull --rebase`.
- Commit mesajı: `<alan>: <ne>` (ör. `toplu: parquet kodek ölçümü`).
- Ham veri ve büyük dosyalar depoya konmaz.

## A'dan notlar (2026-12-09)

A'nın bütün kararları gerekçeleriyle: [kararlar-A.md](kararlar-A.md). Sunum provasında herkes okusun; hoca soruyu kişiye yöneltebilir.

**B için**
- **Tekrar tanımı aynı olmalı.** Toplu hat tekrarı *birebir satır* karşılaştırmasıyla ayıklıyor. `(sensor_id, olay_zamani)` anahtarı kullanılsaydı aynı milisaniyeye düşen 5 farklı ölçüm de silinirdi (`kanit/a8-denetim.txt`). Akışta da aynı tanımı kullanın (bütün sütunlarla `dropDuplicates` + `withWatermark`). Farklı bir tanım seçerseniz gerekçesini yazın, yoksa iki hattın sayıları tutmaz.
- **Bölüm anahtarı (Adım 7):** İskeletin "en büyük anahtarın payı" satırı hatalıydı: son 3 günün sayısını 30 günün toplamına bölüyordu. `toplu_is.py`'nin 7. bölümünde düzeltildi. `sensor_id` için en büyük ÷ ortalama 1,04, yani sıcak nokta yok (`kanit/a8-toplu.txt`). Öteki aday anahtarları (bolge, tarih) siz ölçün.
- **Senaryo kartındaki çekişme:** Geç gelen olaylar 30 saniye ile 30 dakika arasında gecikiyor. Kaybı %1 altında tutmak ~28 dk watermark ister; uyarı ise 10 dk içinde istenmiş. Hangisinden ödün verdiğinizi yazın.
- **Akış sorusu için desen:** 10 sensör (146–155) her gün tek bir saatte yoğun anomali üretiyor ve bu saat günden güne değişiyor (`analiz/grafik-3-arizali-gun-saat.png`). Sabit bir kural bunu yakalayamaz; "son N dakikada anomali oranı eşiği aşan sensör" türü bir akış sorusu yakalar.
- **Veri kaybı:** sensor-153'ün ölçüm sayısı 9.949, öteki sensörler ~15.300 (`analiz/sonuc/s2_sensor_anomali.csv`, `olcum` sütunu). Yönergenin "sensör başına veri kaybı" / "hangi sensör sustu" deseni bu olabilir.
- **Servis deposu (Z6) için toplu sonuçlar:** `s3a://islenmis/iot_sonuc/<soru>/` (Parquet) ve `analiz/sonuc/*.csv`.

**C için**
- **Z1:** Olay başına ~143,5 bayt ölçüldü (410,7 MiB / 3.000.000 satır). Kartın hızıyla ~186 GB ham JSON/gün eder. JSON/Parquet(zstd) oranı ~12, yani ~15 GB Parquet/gün (`rapor/kararlar-A.md` Karar 3). Kendi hesabınızla karşılaştırın.
- **Z10:** Kirli veri tablosu hazır: `kanit/kirli-veri.csv`. Grafikler: `analiz/grafik-1…3`.
- **Z11 adayları (A tarafı):** (1) olay kimliği yok, tekrar ayıklama bayt bayt aynılığa dayanıyor; (2) tek S3 düğümü, `docker compose stop s3` deneyini A yapacak; (3) nesne deposunda atomik yeniden adlandırma yok: yarıda kesilen çıplak Parquet yazması ya veriyi siliyor ya da hatasız eksik okunuyor (1.995.099 / 2.992.770 satır); Delta'da tablo bozulmuyor. Denendi, kanıt `kanit/a10-kesme-*.txt` (kararlar-A.md Karar 9).

## B'den notlar (2026-12-10)

Ayrıntılar ve gerekçeler: [08-akis-hatti.md](08-akis-hatti.md) (Z8) ve `kanit/akis-watermark-deneyi.txt`.

**A için**
- **Senaryo kartındaki çekişme:** Deneyde watermark 28 dk ve `update` modu kullanıldı. Kart oranında (%15 geç) sayıma girmeyen olay %0,56 (sınır en fazla %1). Kafka kayıt zaman damgasından (CreateTime) Spark batch commit'ine kadar gözlenen en büyük süreler 11,9 ve 12,1 s. `append` modunda yaklaşık hesap ~1.740 s, 10 dk hedefini aşar. Uçtan uca 600 s hedefi henüz ölçülmedi (Bölüm 8.2–8.4).
- **Tekrarlar:** Aynı Kafka mesaj gövdesine göre 56 ve 69 tekrar kaydı sayıldı. Deney sorgusu bu tekrarları ayıklamadı (Bölüm 8.4).

**C için**
- **Z11, Kafka durdurma (2026-12-11):** Akış işi çalışırken `docker compose stop kafka` denendi. Kafka kesintisi 106,1 s sürdü. Spark işi zaman aşımıyla (`TimeoutException`, 60 s) sonlandı ve aynı checkpoint ile elle yeniden başlatıldı. Bu koşuda 14.685 kaydın tamamı Kafka'ya teslim edildi; S3/S4 çıktıları bağımsız Kafka hesabıyla eşleşti. Kanıt: `kanit/kirilma-deneyi-kafka.txt`, ölçümler `kanit/olcum/olcum-B.csv` (Z11 satırları). §11.5 ve Tablo 11.1'in 5. satırı için (şu an "denenmedi" / 📝) bu sonuç işlenebilir; yeniden başlatma deneyde elle yapıldı, otomatik yeniden başlatma ve 3 düğümlü Kafka ölçülmedi, yalnız öneri.
- **Ek A, Kafka zamanı:** Konu `CreateTime` kullanıyor; kaydın zaman damgası, üreticinin kayda verdiği zaman damgasıdır. Ek A'daki "Kafka'ya ulaşma anı" ifadesi düzeltilmeli (Bölüm 8.1).
- **Kurulum notu (ekip kararı bekliyor):** Windows'ta S3 sağlık kontrolü düşüyor: busybox `localhost`'u `::1`'e çözüyor, SeaweedFS yalnız IPv4 dinliyor. Geçici çözüm: `docker compose up -d` ardından `docker compose up -d --no-deps s3-kur spark araclar`. `docker-compose.yml` ekip kararına kadar değiştirilmedi.
