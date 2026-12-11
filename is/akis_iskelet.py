# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka 'sensorler' → Spark Structured Streaming → iki akış sorusu → Delta (S3) ya da konsol.

  S3 · Son 10 dakikada anomali oranı eşiği aşan sensör var mı?
       10 dk kayan pencere (1 dk kaydırma) × sensör: ölçüm ve anomali sayısı, oran, eşik bayrağı.
  S4 · Hangi sensör sustu?
       Sensör başına en son olay zamanı; bütün sensörlerin en son olay zamanının 2 dk'dan fazla gerisinde
       kalan ya da hiç görülmemiş sensör (200 sensörlük boyut tablosuna göre) sessiz sayılır.

Çalıştırma (iki ayrı terminalde; iş, üreticiden önce başlatılır):
  1) docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti s3
  2) docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --hiz 50

Çıktı (--cikti s3): <kok>/s3_anomali/ ve <kok>/s4_sessizlik/ Delta tabloları; checkpoint'ler <kok>/_checkpoint/.
Her micro-batch tabloya bir kez eklenir (batch_id sütunu). Aynı pencere sonraki batch'lerde yeni satırla
güncellenir; bir anahtarın güncel değeri en büyük batch_id'li satırıdır.
Bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka, ofset, teslim) · H11 (pencere, watermark, garanti)
"""
import argparse
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sorgular import ANOMALI_ESIK, BOYUT, SEMA   # toplu hatla aynı şema ve anomali tanımı

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["iot"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="konsol: ekrana yaz · s3: Delta tabloları <kok>/s3_anomali/ ve <kok>/s4_sessizlik/")
ap.add_argument("--kok", default="s3a://islenmis/akis/iot",
                help="çıktı ve checkpoint kökü; çıktı tablosu ile checkpoint'i birlikte silinir")
ap.add_argument("--konu", default="sensorler", help="Kafka konusu")
ap.add_argument("--baslangic", default=None,
                help="yalnız ilk açılışta: bölüm:ofset listesi, ör. 0:100,1:90,2:120 (verilmezse latest)")
a = ap.parse_args()

WATERMARK = "28 minutes"          # geç veri en fazla 30 dk; 28 dk'da ölçülen kayıp %0,56 (sınır %1)
PENCERE, KAYMA = "10 minutes", "1 minute"
TETIKLEME = "10 seconds"
S3_EN_AZ_OLCUM = 30               # öneri: az ölçümle oranın sıçramasını önler (50 olay/s'de ~150 / sensör / 10 dk)
S3_ESIK_ORAN = 0.10               # öneri: normal sensör ~%0,3, arızalı saatte ~%50
S4_SESSIZ_SN = 120                # öneri: üreticide susma süresi 5 dk; 0,25 olay/s'de 2 dk boşluk rastlantı değil
TEKRAR_ANAHTARI = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]   # birebir aynı satır

spark = (SparkSession.builder.appName("akis-iot")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
# İlk açılışta (checkpoint yok) okuma 'latest'ten ya da --baslangic ofsetlerinden başlar. Checkpoint varsa
# bu seçenek yok sayılır: iş, checkpoint'te tamamlanmış son batch'in bitiş ofsetinden devam eder.
if a.baslangic:
    ofsetler = {b: int(o) for b, o in (p.split(":") for p in a.baslangic.split(","))}
    baslangic = json.dumps({a.konu: ofsetler})
else:
    baslangic = "latest"
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", baslangic)
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))   # CreateTime: üreticinin kayda verdiği an
              .select("o.*", "kafka_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull()))

# ── 2. S3: 10 dk kayan pencere ─────────────────────────────────────────────
# Tekrarlar birebir aynı satır tanımıyla ayıklanır (toplu hatla aynı). olay_zamani anahtarda olduğu için
# ayıklama durumu watermark geçince silinir. update modu: bir pencerenin satırı olay geldiği batch'te
# yazılır, geç olaylar 28 dk boyunca aynı pencereyi yeniden günceller.
s3 = (olaylar.withWatermark("olay_zamani", WATERMARK)
             .dropDuplicates(TEKRAR_ANAHTARI)
             .groupBy(F.window("olay_zamani", PENCERE, KAYMA), F.col("sensor_id"))
             .agg(F.count("*").alias("olay"),
                  F.count("titresim").alias("olcum"),
                  F.sum((F.col("titresim") >= ANOMALI_ESIK).cast("int")).alias("anomali")))

# ── 3. S4: sensör başına en son olay zamanı ────────────────────────────────
# Geç olaylar eski olay_zamani taşır ve en büyük değeri ilerletmez; susan sensörün geç kayıtları
# sessizliği bozmaz. Tekrar en büyük değeri değiştirmediği için ayıklanmaz. 200 satırlık durum, complete mod.
s4 = (olaylar.groupBy("sensor_id")
             .agg(F.max("olay_zamani").alias("son_olay_zamani"),
                  F.max("kafka_zamani").alias("son_kafka_zamani")))


def s3_satirlari(df, batch_id):
    return (df.select(F.col("window.start").alias("pencere_baslangic"),
                      F.col("window.end").alias("pencere_bitis"),
                      "sensor_id", "olay", "olcum", "anomali")
              .withColumn("oran", F.when(F.col("olcum") > 0, F.col("anomali") / F.col("olcum")))
              .withColumn("esik_asildi", (F.col("olcum") >= S3_EN_AZ_OLCUM) &
                          (F.coalesce(F.col("oran"), F.lit(0.0)) >= S3_ESIK_ORAN))
              .withColumn("batch_id", F.lit(batch_id))
              .withColumn("yazilma_zamani", F.current_timestamp()))


SENSORLER = spark.read.option("header", True).csv(BOYUT).select("sensor_id").cache()


def s4_satirlari(df, batch_id):
    referans = df.agg(F.max("son_olay_zamani")).first()[0]   # bütün sensörlerin en son olay zamanı
    return (SENSORLER.join(df, "sensor_id", "left")
            .withColumn("referans_olay_zamani", F.lit(referans).cast("timestamp"))
            .withColumn("geride_sn", F.col("referans_olay_zamani").cast("double") -
                        F.col("son_olay_zamani").cast("double"))
            .withColumn("sessiz", F.col("son_olay_zamani").isNull() | (F.col("geride_sn") > S4_SESSIZ_SN))
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("yazilma_zamani", F.current_timestamp()))


def delta_yazici(ad, satirlar):
    yol = f"{a.kok}/{ad}"

    def yaz(df, batch_id):
        if df.isEmpty():
            return
        # txnAppId + txnVersion: aynı batch yeniden çalışırsa (çöküş sonrası) Delta yazmayı atlar.
        (satirlar(df, batch_id).write.format("delta").mode("append")
         .option("txnAppId", yol).option("txnVersion", batch_id).save(yol))
    return yaz


# ── 4. Çıktı ───────────────────────────────────────────────────────────────
# Konsol yalnız geliştirme içindir. s3: Kafka ofsetleri checkpoint'te, sonuç Delta'da; her batch tek
# Delta commit'i ve batch numarasıyla idempotent yazılır.
if a.cikti == "konsol":
    (s3.writeStream.outputMode("update").format("console").option("truncate", False)
       .trigger(processingTime=TETIKLEME).start())
    (s4.writeStream.outputMode("complete").format("console").option("numRows", 200)
       .trigger(processingTime=TETIKLEME).start())
else:
    (s3.writeStream.outputMode("update").foreachBatch(delta_yazici("s3_anomali", s3_satirlari))
       .option("checkpointLocation", f"{a.kok}/_checkpoint/s3")
       .trigger(processingTime=TETIKLEME).queryName("s3_anomali").start())
    (s4.writeStream.outputMode("complete").foreachBatch(delta_yazici("s4_sessizlik", s4_satirlari))
       .option("checkpointLocation", f"{a.kok}/_checkpoint/s4")
       .trigger(processingTime=TETIKLEME).queryName("s4_sessizlik").start())

spark.streams.awaitAnyTermination()
