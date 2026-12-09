# -*- coding: utf-8 -*-
"""TOPLU HAT · ham JSON (S3) → temizleme → Parquet + Delta → iki toplu soru + explain().

Çalıştırma (önce toplu veri üretilmiş olmalı):
  docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --toplu 3000000 --gun 30
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot --bekle 300   # Spark UI: localhost:4040

İki toplu soru (tanımları is/sorgular.py):
  S1  Bölgelerin günlük sıcaklık deseni: bölge × Türkiye saati ortalama sıcaklık (eğilim)
  S2  Sensör modeline göre anomali oranı, sensör tablosuyla join (sıralama)
Çıktılar:
  s3a://islenmis/iot/ (Parquet, zstd, tarih=…/ günde 1 dosya) · s3a://tablolar/iot (Delta)
  s3a://islenmis/iot_karantina/ · s3a://islenmis/iot_sonuc/<soru>/
  analiz/sonuc/s1_bolge_saat.csv, s2_model_anomali.csv, s2_sensor_ilk10.csv (grafikler için)
  kanit/explain-1.txt (S2'nin planı) · kanit/a8-toplu.txt (özet)
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, join) · H9 (tablo biçimi)
"""
import argparse, csv, os, time
from pyspark.sql import SparkSession, functions as F
from sorgular import (SEMA, HAM, PARQUET, KARANTINA, SONUC, TABLO, ANOMALI_ESIK,
                      sensorler, temizle, s1_bolge_saat, s2_model_anomali, s2_sensor_ilk10)

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["iot"])
ap.add_argument("--bekle", type=int, default=0, help="sonda Spark UI için kaç saniye beklensin")
a = ap.parse_args()

spark = SparkSession.builder.appName(f"toplu-{a.sablon}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")             # tarih=… klasörleri UTC günü
# Karar (Z2, Adım 6): zstd. snappy 44,1 · zstd 35,3 · gzip 36,4 MB; okuma süreleri bu ölçekte ayırt edilemedi.
spark.conf.set("spark.sql.parquet.compression.codec", "zstd")

ozet = []
def yaz(s=""):
    print(s)
    ozet.append(s)

# ── 1. Ham veriyi oku (şema elle) ──────────────────────────────────────────
t0 = time.time()
ham = spark.read.schema(SEMA).json(HAM)
n_ham = ham.count()
yaz(f"ham satır: {n_ham:,}   ({time.time() - t0:.1f} s)")

# Anomali eşiğinin dayanağı: titreşim dağılımı (0,25'lik kovalar)
yaz("\ntitreşim dağılımı (kova alt sınırı · satır):")
for r in (ham.filter(F.col("titresim").isNotNull())
             .groupBy((F.floor(F.col("titresim") * 4) / 4).alias("kova")).count().orderBy("kova").collect()):
    yaz(f"   {r['kova']:>5.2f}  {r['count']:>10,}")
yaz(f"→ anomali eşiği: titresim ≥ {ANOMALI_ESIK} (0,5–1,5 arası boş)")

# ── 2. Temizle (kirli veri kararı: is/sorgular.py temizle()) ──────────────
sensor = sensorler(spark).cache()
temiz, karantina = temizle(ham, sensor)
temiz = temiz.cache()
n_temiz, n_kar = temiz.count(), karantina.count()
n_tekrar = n_ham - ham.dropDuplicates().count()
say = temiz.agg(F.sum(F.col("bolge_duzeltildi").cast("int")).alias("bolge"),
                *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ["sicaklik", "nem", "titresim"]]).first()
celiski = (ham.filter(F.col("bolge").isNotNull() & F.col("sensor_id").isNotNull())
              .join(sensor.select("sensor_id", F.col("bolge").alias("tb")), "sensor_id")
              .filter(F.col("bolge") != F.col("tb")).count())
yaz("\nkirli veri kararı:")
yaz(f"   birebir tekrar (atıldı)                    {n_tekrar:>7,}")
yaz(f"   sensor_id yok (karantina)                  {n_kar:>7,}")
yaz(f"   bolge yok (sensör tablosundan düzeltildi)  {say['bolge']:>7,}   "
    f"(bolge'si olan satırlarda tabloyla çelişki: {celiski})")
yaz(f"   sicaklik / nem / titresim yok (tutuldu)    {say['sicaklik']:,} / {say['nem']:,} / {say['titresim']:,}")
yaz(f"   temiz satır                                {n_temiz:>7,}")

# ── 3. Parquet ─────────────────────────────────────────────────────────────
# Karar (Z4, Adım 6.4): tarih=…/ bölümlü, repartition("tarih") ile günde tek dosya
# (iskelet 240 × 0,19 MB üretiyordu; şimdi 30 × 1,1 MB, listeleme ~4 kat kısa).
t0 = time.time()
yazilacak = temiz.drop("bolge_duzeltildi", "tr_saat").repartition("tarih")
yazilacak.write.mode("overwrite").partitionBy("tarih").parquet(PARQUET)
karantina.write.mode("overwrite").parquet(KARANTINA)
yaz(f"\nParquet yazıldı: {PARQUET}   ({time.time() - t0:.1f} s) · karantina: {KARANTINA}")

# ── 4. Delta tablosu ───────────────────────────────────────────────────────
# TODO (Adım 10 · Z7): ikinci yazma, zaman yolculuğu, yarıda kesme deneyi.
yazilacak.write.format("delta").mode("overwrite").partitionBy("tarih").save(TABLO)
yaz("Delta sürümleri (son 5):")
for r in (spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`")
               .select("version", "timestamp", "operation").limit(5).collect()):
    yaz(f"   {r['version']}  {r['timestamp']}  {r['operation']}")

# ── 5. İki toplu soru ──────────────────────────────────────────────────────
t = spark.read.parquet(PARQUET).withColumn(
    "tr_saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
sorular = {"s1_bolge_saat": s1_bolge_saat(t),
           "s2_model_anomali": s2_model_anomali(t, sensor),
           "s2_sensor_ilk10": s2_sensor_ilk10(t, sensor)}
os.makedirs("/kit/analiz/sonuc", exist_ok=True)
for ad, df in sorular.items():
    t0 = time.time()
    satirlar = df.collect()
    yaz(f"\n{ad}: {len(satirlar)} satır ({time.time() - t0:.2f} s)")
    with open(f"/kit/analiz/sonuc/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([list(r) for r in satirlar])
    spark.createDataFrame(satirlar, df.schema).write.mode("overwrite").parquet(f"{SONUC}{ad}/")
    if ad != "s1_bolge_saat":
        for r in satirlar:
            yaz("   " + " · ".join(str(v) for v in r))

# ── 6. S2'nin fiziksel planı (Adım 8.2) ────────────────────────────────────
plan = spark._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(
    sorular["s2_model_anomali"]._jdf.queryExecution(), "formatted")
with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f:
    f.write(plan)
yaz("\nS2 planı → kanit/explain-1.txt")
yaz("\n".join("   " + x for x in plan.split("\n\n")[0].splitlines()[1:]))

# ── 7. Çarpıklık kontrolü (H3, H7) ─────────────────────────────────────────
# İskeletteki hata düzeltildi: pay ve payda aynı veriden (bütün tablo).
toplam = t.count()
dagilim = t.groupBy("sensor_id").count()
en = dagilim.agg(F.max("count").alias("en"), F.avg("count").alias("ort")).first()
yaz(f"\nsensor_id çarpıklığı: en büyük anahtar %{100 * en['en'] / toplam:.2f} "
    f"(eşit dağılımda %{100 / dagilim.count():.2f}) · en büyük ÷ ortalama {en['en'] / en['ort']:.2f}")

with open("/kit/kanit/a8-toplu.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(ozet) + "\n")
print("\n→ kanit/a8-toplu.txt · analiz/sonuc/*.csv")
if a.bekle:
    print(f"\nSpark UI açık: http://localhost:4040 — {a.bekle} s bekleniyor (Ctrl+C ile bitirin)")
    time.sleep(a.bekle)
spark.stop()
