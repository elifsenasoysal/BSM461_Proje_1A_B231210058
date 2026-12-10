# Mimari · Z0

> Sorumlu: C + hepsi · Önerilen uzunluk: 2 sayfa
> Girecekler: doldurulmuş omurga şeması (her kutuda ürün + sürüm) + her ok için garanti tablosu (kopya / sıra / bölünme) + kitin tek makine sadeleştirmeleri ve üretimde ne olmalı
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.

> Sorumlu: C + hepsi · **TASLAK (Adım 5).** "?" olan yerler B'nin kararlarıyla dolacak (Adım 15).
> Sürümler: `docker-compose.yml`, `spark-defaults.conf`. Sunum bu şemayla başlar.

## 3.1 Omurga şeması

```
[Olay kaynağı]──▶[Toplama]──────▶[Günlük/Kuyruk]──▶[Akış işleme]──────▶[Servis deposu]──▶[Sunum]
 uretici.py       Kafka üretici   Kafka 4.0.0        Spark 3.5.3          ?                  ?
 (200 sensör      istemcisi       (KRaft, 1 düğüm,   Structured           (MongoDB 7.0       (pano: ?)
  benzetimi)      librdkafka      konu: sensorler,   Streaming            hazır, B seçecek)
                  acks=all,       3 bölüm,           pencere/watermark: ?
                  idempotent      anahtar: sensor_id)
      │                                                                       ▲
      │ (toplu mod: doğrudan)                                                 │
      └──────────▶[Ham depolama]──────────▶[Toplu işleme]─────────────────────┘
                   SeaweedFS 4.48           Spark 3.5.3 + Delta Lake 3.2.1
                   (S3 arayüzü, 1 düğüm)    → s3a://islenmis/iot/ (Parquet, zstd)
                   s3://ham/iot/tarih=…/    → s3a://tablolar/iot (Delta)
                   30 JSON dosyası          → analiz/sonuc/*.csv, grafikler
```

*Şekil 3.1 · Doldurulmuş omurga şeması.*

**Kitin bir kısayolu:** Gerçek sistemde ham depolama Kafka'dan beslenen bir toplama işiyle dolar. Kitte üretici toplu modda 30 günlük geçmişi doğrudan S3'e yazar (`--toplu 3000000 --gun 30`). Bu yüzden şemada ham depolamaya giden ok Kafka'dan değil, kaynaktan çıkıyor.

*Tablo 3.1 · Bileşenler ve sürümleri*

| Kutu | Bileşen | Sürüm | Kaynak |
|---|---|---|---|
| Olay kaynağı | `araclar/uretici.py` (200 sensör benzetimi) | kit, imaj `bsm461-araclar:2` | `docker-compose.yml` |
| Toplama | Kafka üretici istemcisi (confluent-kafka / librdkafka), `acks=all`, idempotent, `linger.ms=20`, lz4 | — | `araclar/uretici.py` |
| Günlük/Kuyruk | Apache Kafka (KRaft, broker + controller tek düğümde) | 4.0.0 | `docker-compose.yml` |
| Akış işleme | Spark Structured Streaming + Kafka bağlayıcısı | Spark 3.5.3, `spark-sql-kafka-0-10` 3.5.3 | `spark-defaults.conf` |
| Ham depolama | SeaweedFS (S3 uyumlu nesne deposu) | 4.48 | `docker-compose.yml` |
| Toplu işleme | Spark + Delta Lake | Spark 3.5.3, Delta 3.2.1, hadoop-aws 3.3.4 | `spark-defaults.conf` |
| Servis deposu | ? (kitte MongoDB hazır) | ? (MongoDB 7.0) | B |
| Sunum | ? (pano) | ? | B |

## 3.2 Garanti tablosu

Her ok için üç soru: ① kaç kopya? ② sıra garantisi var mı? ③ ağ bölünürse ne olur?

*Tablo 3.2 · Garanti tablosu*

| Ok | ① Kopya (kit) | ② Sıra | ③ Ağ bölünürse | Kanıt |
|---|---|---|---|---|
| Kaynak → Toplama/Kafka | 1 (tek düğüm, çoğaltma yok) | Aynı `sensor_id` aynı bölüme gider; idempotent üretici **bölüm içinde** sırayı ve yeniden denemede tekrarsızlığı korur. Bölümler arası sıra yok | Üretici bekletir ve yeniden dener; zaman aşımında mesaj kaybolur. Not: kitteki **tekrarlar** üreticinin aynı olayı bilerek iki kez göndermesidir; idempotence bunları **ayıklamaz** (yalnız ağ yeniden denemelerini ayıklar) | `araclar/uretici.py`; Ek A (bölümler arası sıra gözlemi, tekrar örneği) |
| Kafka → Akış işleme | 1 | Bölüm içinde var, bölümler arası yok; geç olaylar (%15, ≤ 30 dk) olay zamanı sırasını zaten bozar | ? (Spark yeniden dener; checkpoint'ten devam: B'nin yeniden başlatma deneyi) | B |
| Akış işleme → Servis deposu | ? | ? | ? | B |
| Servis deposu → Sunum | ? | ? | ? | B |
| Kaynak → Ham depolama (S3) | 1 (SeaweedFS `replicaPlacement:000` = kopya yok) | Yok (dosyalar; sıra `olay_zamani` ile sonradan kurulur) | — (kitte tek seferlik toplu yazma) | SeaweedFS günlüğü |
| Ham depolama → Toplu işleme | 1 | Yok, gerekmez (toplu iş bütün günü okur) | S3A istemcisi ~5 dk yeniden dener, sonra hata. Kısa kesintide iş hatasız ama ~5 kat uzun biter | `kanit/kirilma-deneyi-s3-uzun.txt`, `-kisa.txt` |
| Toplu işleme → Delta / sonuçlar | 1 | — | Delta commit atomik: yarıda kalan yazma tabloyu bozmaz (sürüm değişmez, yetim dosya kalır) | `kanit/a10-kesme-*.txt` |

## 3.3 Kitin tek makine sadeleştirmeleri ve üretimde ne olmalı

*Tablo 3.3 · Sadeleştirmeler*

| Sadeleştirme (kit) | Riski | Üretimde |
|---|---|---|
| Tek Kafka düğümü, çoğaltma 1 | Düğüm ölünce alım durur; disk kaybında olaylar gider | En az 3 düğüm, `replication.factor=3`, `min.insync.replicas=2` (acks=all ile bir düğüm kaybında yazma sürer) |
| Tek SeaweedFS düğümü, kopya yok | Bütün veri (ham, Parquet, Delta) tek yerde; S3 deneyinde hat durdu | Çoğaltmalı / silme kodlamalı nesne deposu (birden çok düğüm) |
| Spark `local[*]`, tek makine | Shuffle ağdan geçmiyor; ölçümler gerçek kümeden iyimser | Küme (sürücü + birden çok yürütücü); performans kararları orada yeniden ölçülmeli |
| Güvenlik kapalı (PLAINTEXT, sabit anahtarlar) | Kafka ve S3'e herkes erişir | TLS, kimlik doğrulama (SASL), erişim kuralları, gizli anahtar yönetimi |
| Tek kopya Kafka iç konuları (`offsets`, `transaction_state` çoğaltma 1) | Tüketici konumları ve idempotence bilgisi tek düğümde | Çoğaltma 3 |
| Ham depolamayı üretici doğrudan dolduruyor | Gerçek alım yolu (Kafka → S3) denenmemiş oluyor | Kafka'dan S3'e yazan bir toplama işi (ör. Kafka Connect S3 ya da akış işi) |
| Tek Docker ağı, tek bilgisayar | Gerçek ağ bölünmesi denenemiyor; ancak kapsayıcı durdurularak benzetiliyor | Ayrı makineler / bölgeler |
