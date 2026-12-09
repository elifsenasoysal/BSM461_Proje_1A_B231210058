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


# Arızalı sensör sınırı da veriden: sensör başına anomali oranı normal sensörlerde %0,18–0,43,
# en yüksek 10 sensörde %2,27–2,52; arası boş. Sınır boşluğun ortası (≈ iki ucun geometrik ortalaması).
ARIZALI_ESIK_YUZDE = 1.0


def s2_sensor_anomali(t, sensor, yayin=True):
    """S2 · sıralama: sensör başına anomali oranı, modeli ve kurulum yılıyla (sensör tablosuyla join).
    Join olay düzeyinde yapılır (3 M satır × 200 satırlık boyut tablosu). yayin=True: küçük tablo açıkça
    broadcast edilir (Adım 8.4 kararı); yayin=False: ipucu yok, strateji Spark'ın eşiğine kalır."""
    boyut = sensor.select("sensor_id", "model", "kurulum_yili")
    return (t.filter(F.col("titresim").isNotNull())
             .join(F.broadcast(boyut) if yayin else boyut, "sensor_id")
             .groupBy("sensor_id", "bolge", "model", "kurulum_yili")
             .agg(F.count("*").alias("olcum"),
                  F.sum((F.col("titresim") >= ANOMALI_ESIK).cast("int")).alias("anomali"))
             .withColumn("anomali_yuzde", F.round(F.col("anomali") / F.col("olcum") * 100, 3))
             .withColumn("arizali", F.col("anomali_yuzde") > ARIZALI_ESIK_YUZDE)
             .orderBy(F.desc("anomali_yuzde")))


def s2_model_ayrimi(sensor_sonuc):
    """S2'nin denetimi: model düzeyinde oran, arızalı sensörler dahil ve hariç.
    Amaç: yüksek oranın modelden mi, belirli sensörlerden mi geldiğini ayırmak."""
    return (sensor_sonuc.groupBy("model")
            .agg(F.countDistinct("sensor_id").alias("sensor"),
                 F.sum(F.col("arizali").cast("int")).alias("arizali_sensor"),
                 F.round(F.sum("anomali") / F.sum("olcum") * 100, 3).alias("yuzde_hepsi"),
                 F.round(F.sum(F.when(~F.col("arizali"), F.col("anomali"))) /
                         F.sum(F.when(~F.col("arizali"), F.col("olcum"))) * 100, 3).alias("yuzde_arizalilar_haric"))
            .orderBy(F.desc("yuzde_hepsi")))


def s2_arizali_gun_saat(t, arizali_idler):
    """S2'nin zaman deseni: arızalı sensörlerin anomalileri gün × saat (UTC). Arıza her gün tek bir saatte mi?"""
    return (t.filter(F.col("sensor_id").isin(arizali_idler) & (F.col("titresim") >= ANOMALI_ESIK))
             .groupBy("tarih", F.hour("olay_zamani").alias("utc_saat")).count()
             .orderBy("tarih", "utc_saat"))
