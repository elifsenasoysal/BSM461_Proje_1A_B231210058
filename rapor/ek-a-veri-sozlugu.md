# Ek A · Veri sözlüğü ve dört kusur

> Kaynak: Kafka `sensorler` konusundan okunan 20 olay (2026-12-10, `uretici.py --grup B231210058 --sablon iot --hiz 5 --sure 10`), toplu veri ölçümleri (`kanit/`)

## A.1 Olay tablosu (Kafka konusu `sensorler`, toplu: `s3://ham/iot/tarih=…/`)

Her satır tek bir ölçümdür. Biçim: JSON Lines (her satır bir JSON nesnesi). Kafka mesaj anahtarı: `sensor_id`.

*Tablo A.1 · Olay alanları*

| Alan | Tip (Spark) | Anlamı | Örnek |
|---|---|---|---|
| `olay_zamani` | metin → `timestamp` | Ölçümün sensörde yapıldığı an (olay zamanı). ISO-8601, UTC (`Z`), milisaniye. Kafka'ya ulaşma anı (işlem zamanı) ayrı bir bilgidir; geç olaylarda ikisi dakikalarca ayrışır | `2026-12-10T11:18:16.532Z` |
| `sensor_id` | metin | Ölçümü yapan sensörün kimliği, `sensor-001` … `sensor-200` | `sensor-098` |
| `bolge` | metin | Sensörün bulunduğu bölge (7 değer: Akdeniz, Doğu Anadolu, Ege, Güneydoğu, İç Anadolu, Karadeniz, Marmara) | `Marmara` |
| `sicaklik` | `double` | Sıcaklık ölçümü | `25.72` |
| `nem` | `double` | Nem ölçümü | `50.6` |
| `titresim` | `double` | Titreşim ölçümü. Normal 0–0,5; anomali ≥ 1,0 (eşik veriden seçildi, `rapor/kararlar-A.md` Karar 5) | `0.159` |

Birimler veride yazılı değildir. Raporda sıcaklık °C, nem % bağıl nem olarak okunmuştur (varsayım).

Olay başına ortalama boyut: **143,5 bayt** (ham JSON, 3.000.000 olay; `kanit/a6-olcum.txt`).

## A.2 Boyut tablosu `sensorler.csv` (`s3://ham/boyut/iot/`, 200 satır)

*Tablo A.2 · Sensör tablosu alanları*

| Alan | Tip | Anlamı | Örnek |
|---|---|---|---|
| `sensor_id` | metin | Join anahtarı | `sensor-148` |
| `bolge` | metin | Sensörün bölgesi (olaydaki `bolge` eksikse buradan düzeltilir) | `Ege` |
| `model` | metin | Sensör modeli: TX-200 (22), SN-10 (49), KM-5 (54), TX-100 (35), SN-12 (40) | `TX-200` |
| `kurulum_yili` | tamsayı | Kurulum yılı | `2025` |

Model sayıları: `analiz/sonuc/s2_model_ayrimi.csv`.

## A.3 Üreticinin bilerek eklediği dört kusur: verimizden örnekler

*Tablo A.3 · Dört kusur*

| Kusur | Verimizden örnek | Ne kadar? | Nerede ele alındı? |
|---|---|---|---|
| **Geç olay** | Aşağıdaki 3 satır | 20 örnek olayın 3'ü (yalnız örnek, oran kanıtı değil). Kart: olayların %15'i, en fazla 30 dk | Akış hattı, watermark (Bölüm 8) |
| **Kirli kayıt** | `{"olay_zamani": "2026-12-10T11:18:16.532Z", "sensor_id": null, "bolge": "Akdeniz", "sicaklik": 32.55, "nem": 42.4, "titresim": 0.241}` | Toplu veride 5.912 satır, %0,197 (`kanit/a6-olcum.txt`) | Toplu hat temizleme (Bölüm 10, Tablo 10.1) |
| **Tekrar eden olay** | `{"olay_zamani": "2026-12-10T13:33:34.166Z", "sensor_id": "sensor-010", "bolge": "İç Anadolu", "sicaklik": 44.12, "nem": 57.1, "titresim": 2.025}` Kafka'da iki kez | Akış örneğinde ~2.990 olayda 6 birebir tekrar (~%0,2). Toplu veride 6.003 (`kanit/kirli-veri.csv`) | Toplu: birebir satır karşılaştırması; akış: aynı tanım (Bölüm 8) |
| **Çarpık anahtar** | `sensor_id` için en büyük anahtar toplamın %0,52'si (eşit dağılımda %0,50); en büyük ÷ ortalama **1,04** | Bu şablonda `sensor_id`'de sıcak nokta **yok** | Bölümleme (Bölüm 6): öteki aday anahtarlar B tarafından ölçülüyor |

**Geç olay örnekleri.** Üretici bu olayları 2026-12-10 UTC 11:18:16 – 11:18:26 arasında gönderdi; aşağıdaki üç olayın `olay_zamani` değeri bu aralıktan dakikalarca öncedir:

*Tablo A.4 · Geç olay örnekleri*

| Okuma sırası | `olay_zamani` (UTC) | Yaklaşık gecikme |
|---|---|---|
| 5 | `11:08:32.620` | ~10 dk |
| 9 | `10:56:24.784` | ~22 dk |
| 14 | `10:48:28.280` | ~30 dk |

**Tekrar örneği nasıl bulundu?** 2026-12-10'da konuya ~2.990 olay gönderildi (`--hiz 100 --sure 30` ile 2.938 + önceki 50), sonra konunun tamamı okunup birebir aynı satırlar listelendi:

```
kafka-console-consumer.sh --topic sensorler --from-beginning --timeout-ms 10000 | sort | uniq -d
```

6 satır iki kez bulundu; oran kitin varsayılanıyla (%0,2) uyumlu. Seçilen örnek bir **anomali** ölçümüdür (titreşim 2,025): tekrar ayıklanmazsa aynı arıza iki kez sayılır ve akış hattının anomali oranı (S3) şişer.

**Ek gözlem: sıra garantisi.** Okunan 17–19. olaylar (`11:18:16`), 15–16. olaylardan (`11:18:25`) sonra geldi. `sensorler` konusu 3 bölümlüdür; okuyucu bölümleri sırayla okur. Kafka sırayı yalnız **bir bölümün içinde** garanti eder, bölümler arasında etmez (Bölüm 3, garanti tablosu).
