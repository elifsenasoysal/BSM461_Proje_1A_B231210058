# BSM461_Proje_1A_B231210058

BSM 461 Büyük Veriye Giriş · Dönem Projesi · 2026-2027 Güz

| | |
|---|---|
| Grup kodu | `B231210058` |
| Şube | 1A |
| Şablon | 3 · IoT sensör telemetrisi ve anomali (`--sablon iot`, Kafka konusu `sensorler`) |
| Üyeler | Elif Sena Soysal (A · depolama ve toplu hat) · İrem Güzel (B · akış ve servis) · Melike Türkdal (C · ölçek, kalite, kırılma, rapor) |

Kitin kendi belgesi: [KIT-README.md](KIT-README.md). İş bölümü ve çalışma düzeni: [rapor/00-is-bolumu.md](rapor/00-is-bolumu.md).

## Sıfırdan çalıştırma

Gereksinim: Docker Desktop, Docker'a en az 5 GB bellek. Bütün komutlar deponun kök klasöründe çalıştırılır.

> **Windows notu:** Docker Desktop'ta S3 kapsayıcısı `unhealthy` kalabilir ve öteki servisler başlamaz (`dependency failed to start: container bsm461-s3 is unhealthy`). Sebep: sağlık kontrolü `localhost`'a bağlanıyor, kapsayıcı içinde `localhost` IPv6'ya (`::1`) çözülüyor, SeaweedFS ise yalnız IPv4 dinliyor. Çözüm: deponun kökünde `docker-compose.override.yml` oluşturun (Compose bunu kendiliğinden okur):
>
> ```yaml
> services:
>   s3:
>     healthcheck:
>       test: ["CMD-SHELL", "wget -q -O /dev/null http://127.0.0.1:9333/cluster/status"]
> ```

```bash
# 1) Ortam
docker compose up -d
./dogrula.sh --tam

# 2) Senaryo kartı
docker compose exec araclar python araclar/senaryo.py --grup B231210058 --sablon iot

# 3) Toplu (geçmiş) veri → s3://ham/iot/tarih=…/ ve boyut tablosu s3://ham/boyut/iot/
docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --toplu 3000000 --gun 30

# 4) Toplu hat: temizleme, Parquet, iki toplu soru, explain → kanit/a8-toplu.txt, kanit/explain-1.txt, analiz/sonuc/
docker compose exec spark spark-submit is/toplu_is.py --sablon iot

# 5) Adım 6 ölçümleri (biçim, kodek, dosya sayısı, kirli veri, dosya düzeni) → kanit/olcum/olcum-A.csv
docker compose exec spark spark-submit is/a6_olcum.py
docker compose exec spark spark-submit is/a6_duzen.py
docker compose exec spark spark-submit is/a6_duzen.py --ters

# 6) Adım 8: performans kararı (broadcast ↔ sort-merge join) → kanit/a8-performans.txt
docker compose exec spark spark-submit is/a8_performans.py

# 7) Adım 10 · Delta tablosu: iki sürüm + zaman yolculuğu → kanit/a10-delta.txt
docker compose exec spark spark-submit is/a10_delta.py
#    Yarıda kesme deneyi (Ctrl+C ile aynı sinyal) → kanit/a10-kesme-*.txt
bash is/a10_kesme.sh delta 1            # Delta tablosuna yazarken kes
bash is/a10_kesme.sh parquet 1          # çıplak Parquet: dosyalar geçici klasördeyken kes
bash is/a10_kesme.sh parquet 0 son      # çıplak Parquet: dosyalar son yerine taşınırken kes

# 8) Adım 14 · kırılma deneyi: toplu iş yazarken S3 durursa → kanit/kirilma-deneyi-s3-*.txt (her biri ~1–6 dk)
bash is/kirilma_s3.sh 0                 # depo geri gelmiyor
bash is/kirilma_s3.sh 20                # depo 20 s sonra geri geliyor

# 9) Kararların denetimi (tekrar tanımı, değer aralıkları, anomali tanımı, gün sınırı) → kanit/a8-denetim.txt
docker compose exec araclar python analiz/a8_denetim.py

# 10) Grafikler (kendi bilgisayarınızda, pandas + matplotlib) → analiz/grafik-*.png
python analiz/grafikler.py
```

Akış hattı, servis deposu ve pano. İş ve üretici iki ayrı terminalde çalışır; iş `latest`'ten okuduğu için önce iş başlatılır.

Aşağıdaki komut bloğunu Bash ile çalıştırın. Windows'ta Git Bash kullanabilirsiniz.

```bash
# 11) Kafka konusu: yoksa açılır (3 bölüm, broker varsayılanı), varsa bir şey yapılmaz.
#     Git Bash'te /opt yolu çevrilmesin diye komutun başına MSYS_NO_PATHCONV=1 ekleyin.
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic sensorler

# 12) Akış işi (S3 anomali oranı, S4 sessiz sensör) → Delta: s3a://islenmis/akis/iot/s3_anomali ve s4_sessizlik,
#     checkpoint s3a://islenmis/akis/iot/_checkpoint/. Kökte checkpoint varsa iş kaldığı yerden devam eder.
#     İlk çalıştırmada üreticiyi başlatmadan önce her iki sorgunun Kafka başlangıç ofsetini kaydetmesini bekleyin:
#     _checkpoint/s3/sources/0/0 ve _checkpoint/s4/sources/0/0.
docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti s3 --kok s3a://islenmis/akis/iot   # terminal 1
docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --hiz 50 --sure 300          # terminal 2
#     Üretici bitince iki sorgunun da konunun ucuna ulaştığını denetleyin (commit'lenen son batch'in bitiş
#     ofseti = Kafka uç ofseti). İki satırda da "uçta: True" görülünce terminal 1'de işi Ctrl+C ile durdurun.
docker compose exec -T araclar python - islenmis akis/iot <<'EOF'
import json, sys
sys.path.insert(0, "araclar")
from confluent_kafka import Consumer, TopicPartition
from ortak import KAFKA, s3
kova, kok = sys.argv[1], sys.argv[2]
tuketici = Consumer({"bootstrap.servers": KAFKA, "group.id": "readme-uc-denetimi"})
bolumler = tuketici.list_topics("sensorler", timeout=10).topics["sensorler"].partitions
uc = {str(b): tuketici.get_watermark_offsets(TopicPartition("sensorler", b), timeout=10)[1] for b in bolumler}
tuketici.close()
istemci = s3()
for sorgu in ("s3", "s4"):
    sayfalar = istemci.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=f"{kok}/_checkpoint/{sorgu}/commits/")
    son = max(
        (
            int(n["Key"].rsplit("/", 1)[1])
            for n in sayfalar.search("Contents")
            if n and n["Key"].rsplit("/", 1)[1].isdigit()
        ),
        default=None,
    )
    if son is None:
        print(f"{sorgu}: tamamlanmış batch yok, biraz bekleyip tekrar deneyin.")
        continue
    govde = istemci.get_object(Bucket=kova, Key=f"{kok}/_checkpoint/{sorgu}/offsets/{son}")["Body"].read().decode()
    okunan = json.loads(govde.strip().splitlines()[-1])["sensorler"]
    print(f"{sorgu}: commit'lenen son batch {son} · okunan {okunan} · Kafka ucu {uc} · uçta: {okunan == uc}")
EOF

# 13) Servis deposu: iki Delta tablosunun son sürümü → MongoDB servis veritabanı (anomali_pencere, sensor_durum)
#     --packages, spark-defaults.conf'taki listenin yerine geçtiği için listeyi bütünüyle verir.
docker compose --profile servis up -d mongo
docker compose exec spark spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \
    is/servis_mongo_yukle.py --kok s3a://islenmis/akis/iot

# 14) Pano: MongoDB → analiz/servis-pano.html (--yenile 30 ile 30 s'de bir yeniden sorgular)
docker compose exec araclar python is/servis_pano.py
```

### Adım 14 · Tepe yük deneyi (C) → kanit/kirilma-deneyi-tepe.txt

Her yük düzeyi (50, 200, 1000, 3000 olay/s) için iki terminal; Terminal 1'de `HAZIR` görününce Terminal 2'yi başlatın. İş, üretici bitip kuyruk eriyince kendiliğinden durur.

```bash
# Terminal 1
docker compose exec spark spark-submit --master local[8] is/kirilma_tepe.py kos --etiket hiz-200 --hiz 200 \
    --makine "<bilgisayar · Docker belleği ve CPU · Spark local[8]>"
# Terminal 2
docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --hiz 200 --sure 180
# Özet tablo, kayıtlardan yeniden
docker compose exec spark python3 is/kirilma_tepe.py rapor
```

### Ölçümlerin birleştirilmesi → kanit/olcumler.csv

`kanit/olcum/olcum-A.csv`, `olcum-B.csv`, `olcum-C.csv` tek tabloda birleşir:

```bash
docker compose exec araclar python analiz/olcumler_birlestir.py
```

Ham veri depoya konmaz: aynı grup koduyla üretici her seferinde aynı veriyi üretir.

## Klasörler

```
is/        Spark işleri (toplu ve akış)
analiz/    Python analiz betikleri ve grafikler
araclar/   kitin araçları (üretici, senaryo, doğrulama)
kanit/     senaryo kartı, ekran görüntüleri, explain çıktıları, ölçümler, kırılma deneyi
rapor/     rapor bölümleri (Bölüm 6 sırasıyla)
```
