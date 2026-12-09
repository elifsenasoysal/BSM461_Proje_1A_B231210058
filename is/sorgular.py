# -*- coding: utf-8 -*-
"""Toplu hattın ortak tanımları: şema, kirli veri kararı, iki toplu soru.
toplu_is.py ve a8_performans.py aynı tanımları kullanır (ölçülen sorgu = teslim edilen sorgu).
"""
from pyspark.sql import functions as F, types as T

HAM = "s3a://ham/iot/"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
PARQUET = "s3a://islenmis/iot/"
KARANTINA = "s3a://islenmis/iot_karantina/"
SONUC = "s3a://islenmis/iot_sonuc/"
TABLO = "s3a://tablolar/iot"

# Şema elle verilir (H2): çıkarım bütün veriyi bir kez fazladan okuyordu (4,09 s, kanit/a6-olcum.txt).
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("sicaklik", T.DoubleType()),
    T.StructField("nem", T.DoubleType()),
    T.StructField("titresim", T.DoubleType()),
])

# Anomali eşiği verinin kendisinden: titreşim iki kümeye ayrılıyor (0–0,5 normal, 1,5–4 anomali),
# 0,5–1,5 arası boş (kanit/a8-toplu.txt, dağılım tablosu). Eşik boşluğun ortası.
ANOMALI_ESIK = 1.0


def sensorler(spark):
    return spark.read.option("header", True).option("inferSchema", True).csv(BOYUT)


def temizle(ham, sensor):
    """Kirli veri kararı (Z10):
    - birebir tekrar eden satır  → biri atılır (üretici aynı olayı ikinci kez yazıyor)
    - sensor_id yok              → karantina (ölçüm hiçbir sensöre, modele ya da bölgeye bağlanamaz)
    - bolge yok                  → düzeltilir: sensör tablosundaki bölgesi yazılır
    - sicaklik / nem / titresim yok → tutulur; yalnız o ölçümün ortalamasına girmez (Spark null'ları atlar)
    Döndürür: (temiz, karantina)
    """
    tekil = (ham.dropDuplicates()
                .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    karantina = tekil.filter(F.col("sensor_id").isNull() | F.col("olay_zamani").isNull())
    s = sensor.select("sensor_id", F.col("bolge").alias("tablo_bolge"), "model", "kurulum_yili")
    temiz = (tekil.filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
                  .join(F.broadcast(s), "sensor_id", "left")
                  .withColumn("bolge_duzeltildi", F.col("bolge").isNull())
                  .withColumn("bolge", F.coalesce("bolge", "tablo_bolge"))
                  .drop("tablo_bolge", "model", "kurulum_yili")
                  .withColumn("tarih", F.to_date("olay_zamani"))
                  .withColumn("tr_saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul"))))
    return temiz, karantina


def s1_bolge_saat(t):
    """S1 · eğilim: bölgelerin günlük sıcaklık deseni. Bölge × Türkiye saati: ortalama sıcaklık, ölçüm sayısı."""
    return (t.filter(F.col("sicaklik").isNotNull() & (F.col("titresim").isNull() | (F.col("titresim") < ANOMALI_ESIK)))
             .groupBy("bolge", "tr_saat")
             .agg(F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"), F.count("*").alias("olcum"))
             .orderBy("bolge", "tr_saat"))


def s2_model_anomali(t, sensor):
    """S2 · sıralama: sensör modeline göre anomali oranı (sensör tablosuyla join). Çoktan aza."""
    return (t.filter(F.col("titresim").isNotNull())
             .join(sensor.select("sensor_id", "model"), "sensor_id")
             .groupBy("model")
             .agg(F.count("*").alias("olcum"),
                  F.sum((F.col("titresim") >= ANOMALI_ESIK).cast("int")).alias("anomali"),
                  F.countDistinct("sensor_id").alias("sensor"))
             .withColumn("anomali_yuzde", F.round(F.col("anomali") / F.col("olcum") * 100, 3))
             .orderBy(F.desc("anomali_yuzde")))


def s2_sensor_ilk10(t, sensor):
    """S2'nin ayrıntısı: en çok anomali üreten 10 sensör, modeli ve bölgesiyle."""
    return (t.filter(F.col("titresim") >= ANOMALI_ESIK)
             .groupBy("sensor_id").count()
             .join(sensor, "sensor_id")
             .orderBy(F.desc("count")).limit(10))
