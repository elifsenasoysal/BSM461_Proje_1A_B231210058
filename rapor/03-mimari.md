# Mimari · Z0

> Sorumlu: C + hepsi · Önerilen uzunluk: 2 sayfa
> Girecekler: doldurulmuş omurga şeması (her kutuda ürün + sürüm) + her ok için garanti tablosu (kopya / sıra / bölünme) + kitin tek makine sadeleştirmeleri ve üretimde ne olmalı
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.

> Sorumlu: C + hepsi · **Son hal (Adım 15).** Ayrıntılar: akış Bölüm 8, servis ve pano Bölüm 9, kırılma Bölüm 11.
> Sürümler: `docker-compose.yml`, `spark-defaults.conf`. Sunum bu şemayla başlar.

## 3.1 Omurga şeması

```
[Olay kaynağı]──▶[Toplama]──────▶[Günlük/Kuyruk]──▶[Akış işleme]──────────▶[Servis deposu]──────▶[Sunum]
 uretici.py       Kafka üretici   Kafka 4.0.0        Spark 3.5.3              MongoDB 7.0            Python pano
 (200 sensör      istemcisi       (KRaft, 1 düğüm,   Structured Streaming     (1 düğüm)              is/servis_pano.py
  benzetimi)      librdkafka      konu: sensorler,   S3: 10 dk kayan pencere  sensor_durum,          → analiz/
                  acks=all,       3 bölüm,           (1 dk kaydırma), update  anomali_pencere        servis-pano.html
                  idempotent      anahtar: sensor_id) S4: sensör başına son   ▲ is/servis_mongo_
                                                     olay, complete           │ yukle.py (Delta →
                                                     watermark 28 dk          │ MongoDB, _id upsert)
                                                     → Delta (foreachBatch)───┘
      │                                                                              ▲
      │ (toplu mod: doğrudan)                                                        │
      └──────────▶[Ham depolama]──────────▶[Toplu işleme]────────────────────────────┘
                   SeaweedFS 4.48           Spark 3.5.3 + Delta Lake 3.2.1
                   (S3 arayüzü, 1 düğüm)    → s3a://islenmis/iot/ (Parquet, zstd)
                   s3://ham/iot/tarih=…/    → s3a://tablolar/iot (Delta)
                   30 JSON dosyası          → analiz/sonuc/*.csv, grafikler
```

*Şekil 3.1 · Doldurulmuş omurga şeması.*

**Akış çıktısı nasıl servise ulaşıyor?** Akış işi iki sorgunun sonucunu her batch'te Delta tablolarına ekler (`foreachBatch`, `txnAppId`/`txnVersion` ile). `is/servis_mongo_yukle.py` bu tablolardan anahtar başına en son satırı alıp MongoDB'ye `_id` üzerinden upsert eder; pano MongoDB'den okur (Bölüm 9.3, 9.6). Toplu hattın sonuçları (S1, S2) grafik ve CSV olarak sunulur, servis deposuna yazılmaz.

**Kitin bir kısayolu:** Gerçek sistemde ham depolama Kafka'dan beslenen bir toplama işiyle dolar. Kitte üretici toplu modda 30 günlük geçmişi doğrudan S3'e yazar (`--toplu 3000000 --gun 30`). Bu yüzden şemada ham depolamaya giden ok Kafka'dan değil, kaynaktan çıkıyor.

*Tablo 3.1 · Bileşenler ve sürümleri*

| Kutu | Bileşen | Sürüm | Kaynak |
|---|---|---|---|
| Olay kaynağı | `araclar/uretici.py` (200 sensör benzetimi) | kit, imaj `bsm461-araclar:2` | `docker-compose.yml` |
| Toplama | Kafka üretici istemcisi (confluent-kafka / librdkafka), `acks=all`, idempotent, `linger.ms=20`, lz4 | — | `araclar/uretici.py` |
| Günlük/Kuyruk | Apache Kafka (KRaft, broker + controller tek düğümde) | 4.0.0 | `docker-compose.yml` |
| Akış işleme | Spark Structured Streaming + Kafka bağlayıcısı; çıktı Delta (`is/akis_iskelet.py`) | Spark 3.5.3, `spark-sql-kafka-0-10` 3.5.3, Delta 3.2.1 | `spark-defaults.conf`, Bölüm 8 |
| Ham depolama | SeaweedFS (S3 uyumlu nesne deposu) | 4.48 | `docker-compose.yml` |
| Toplu işleme | Spark + Delta Lake | Spark 3.5.3, Delta 3.2.1, hadoop-aws 3.3.4 | `spark-defaults.conf` |
| Servis deposu | MongoDB (tek düğüm, profil `servis`); Delta → MongoDB yükleme `is/servis_mongo_yukle.py` | 7.0 | `docker-compose.yml`, Bölüm 9 |
| Sunum | Python pano (`is/servis_pano.py` → `analiz/servis-pano.html`, pymongo, SVG grafikler) | — | Bölüm 9.6 |

## 3.2 Garanti tablosu

Her ok için üç soru: ① kaç kopya? ② sıra garantisi var mı? ③ ağ bölünürse ne olur?

*Tablo 3.2 · Garanti tablosu*

| Ok | ① Kopya (kit) | ② Sıra | ③ Ağ bölünürse | Kanıt |
|---|---|---|---|---|
| Kaynak → Toplama/Kafka | 1 (tek düğüm, çoğaltma yok) | Aynı `sensor_id` aynı bölüme gider; idempotent üretici **bölüm içinde** sırayı ve yeniden denemede tekrarsızlığı korur. Bölümler arası sıra yok | Üretici bekletir ve yeniden dener; zaman aşımında mesaj kaybolur. Not: kitteki **tekrarlar** üreticinin aynı olayı bilerek iki kez göndermesidir; idempotence bunları **ayıklamaz** (yalnız ağ yeniden denemelerini ayıklar) | `araclar/uretici.py`; Ek A (bölümler arası sıra gözlemi, tekrar örneği) |
| Kafka → Akış işleme | 1 | Bölüm içinde var, bölümler arası yok; geç olaylar (%15, ≤ 30 dk) olay zamanı sırasını zaten bozar; pencereleme olay zamanıyla yapıldığı için sıra gerekmez | Kafka 106 s durunca akış işi ~60 s sonra `TimeoutException` ile düştü; aynı checkpoint ile elle yeniden başlatılınca ofset zinciri boşluksuz sürdü, kayıp ve çift yazım yok. Üretici kesinti boyunca 5.168 olayı tamponda tuttu, hepsi teslim edildi | `kanit/kirilma-deneyi-kafka.txt`, `kanit/akis-yeniden-baslatma.txt` |
| Akış işleme → Delta → Servis deposu | 1 (Delta S3'te tek kopya; MongoDB tek düğüm) | Batch sırası `batch_id` ile; update modunda aynı (pencere, sensör) birden çok batch'te güncellenir, yükleyici anahtar başına en büyük `batch_id`'yi alır | Delta yazımı batch başına atomik (`txnVersion` = batch_id). MongoDB'ye yükleme `_id` upsert: yükleme düşerse yeniden çalıştırmak aynı sonucu verir. Uçtan uca "tam bir kez" iddia edilmiyor (Bölüm 8.6) | `kanit/akis-yeniden-baslatma.txt`, Bölüm 9.3 |
| Servis deposu → Sunum | 1 | Sıra gerekmez: pano her üretimde güncel belgeleri okur | MongoDB'ye ulaşılamazsa pano üretilemez; son üretilen HTML eski veriyle kalır (yükleme zamanı sayfada yazılı) | Bölüm 9.6 |
| Kaynak → Ham depolama (S3) | 1 (SeaweedFS `replicaPlacement:000` = kopya yok) | Yok (dosyalar; sıra `olay_zamani` ile sonradan kurulur) | — (kitte tek seferlik toplu yazma) | SeaweedFS günlüğü |
| Ham depolama → Toplu işleme | 1 | Yok, gerekmez (toplu iş bütün günü okur) | S3A istemcisi ~5 dk yeniden dener, sonra hata. Kısa kesintide iş hatasız ama ~5 kat uzun biter | `kanit/kirilma-deneyi-s3-uzun.txt`, `-kisa.txt` |
| Toplu işleme → Delta / sonuçlar | 1 | — | Delta commit atomik: yarıda kalan yazma tabloyu bozmaz (sürüm değişmez, yetim dosya kalır) | `kanit/a10-kesme-*.txt` |

## 3.3 Kitin tek makine sadeleştirmeleri ve üretimde ne olmalı

*Tablo 3.3 · Sadeleştirmeler*

| Sadeleştirme (kit) | Riski | Üretimde |
|---|---|---|
| Tek Kafka düğümü, çoğaltma 1 | Düğüm ölünce alım durur ve akış işi düşer (denendi: Bölüm 11.5); disk kaybında olaylar gider | En az 3 düğüm, `replication.factor=3`, `min.insync.replicas=2` (acks=all ile bir düğüm kaybında yazma sürer) |
| Tek SeaweedFS düğümü, kopya yok | Bütün veri (ham, Parquet, Delta) tek yerde; S3 deneyinde hat durdu | Çoğaltmalı / silme kodlamalı nesne deposu (birden çok düğüm) |
| Spark `local[*]`, tek makine, sürücü belleği 1 GB | Shuffle ağdan geçmiyor; ölçümler gerçek kümeden iyimser | Küme (sürücü + birden çok yürütücü); performans kararları orada yeniden ölçülmeli |
| Güvenlik kapalı (PLAINTEXT, sabit anahtarlar) | Kafka ve S3'e herkes erişir | TLS, kimlik doğrulama (SASL), erişim kuralları, gizli anahtar yönetimi |
| Tek kopya Kafka iç konuları (`offsets`, `transaction_state` çoğaltma 1) | Tüketici konumları ve idempotence bilgisi tek düğümde | Çoğaltma 3 |
| Ham depolamayı üretici doğrudan dolduruyor | Gerçek alım yolu (Kafka → S3) denenmemiş oluyor | Kafka'dan S3'e yazan bir toplama işi (ör. Kafka Connect S3 ya da akış işi) |
| Tek MongoDB düğümü | Servis deposu durunca pano ve sorgular durur | Replika seti (3 üye); büyürse `anomali_pencere` için `{sensor_id, pencere_baslangic}` shard anahtarı (Bölüm 9.5) |
| Akış işi düşünce elle yeniden başlatıldı | Kafka kesintisinde iş kendiliğinden geri gelmiyor | İşi yöneten bir sistem (ör. kapsayıcı yeniden başlatma politikası, küme yöneticisi) ve iş durumu alarmı |
| Tek Docker ağı, tek bilgisayar | Gerçek ağ bölünmesi denenemiyor; ancak kapsayıcı durdurularak benzetiliyor | Ayrı makineler / bölgeler |
