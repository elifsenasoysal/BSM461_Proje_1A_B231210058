# -*- coding: utf-8 -*-
"""Adım 6.4 · dosya düzeni ve küçük dosya problemi · Z4 (+ Z2 kodek kararı).

Aynı temizlenmiş veriyi iki düzende yazar ve karşılaştırır:
  önce : iskeletin düzeni   → snappy, tarih=…/ bölümlü, shuffle'dan gelen 8 parça × 30 gün
  sonra: bizim kararımız    → zstd,   tarih=…/ bölümlü, repartition("tarih") ile günde 1 dosya
Her düzen için: yazma süresi, dosya sayısı, toplam ve ortalama boyut, klasörü listeleme süresi,
aynı sorgunun süresi (TEKRAR kez). Sonuçlar kanit/olcum/olcum-A.csv dosyasına eklenir.

  docker compose exec spark spark-submit is/a6_duzen.py
  docker compose exec spark spark-submit is/a6_duzen.py --ters   # sıra etkisi denetimi: önce 'sonra' yazılır
"""
import argparse, csv, datetime, os, statistics, time
from pyspark.sql import SparkSession, functions as F

TEKRAR = 3
MAKINE = "MacBook Air M2 16 GB · Docker 7,75 GB 8 CPU · Spark local[*] driver 1g"
HAM = "s3a://ham/iot/"
KOK = "s3a://islenmis/iot_duzen/"
CSV = "/kit/kanit/olcum/olcum-A.csv"
MB = 1024 * 1024

ap = argparse.ArgumentParser()
ap.add_argument("--ters", action="store_true", help="düzenleri ters sırayla ölç (ısınma etkisini dışlamak için)")
a = ap.parse_args()

spark = SparkSession.builder.appName("a6-duzen").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
satirlar = []


def kaydet(bilesen, ne, kac_kez, sonuc, birim, notu=""):
    satirlar.append(["A", bilesen, ne, kac_kez, sonuc, birim, MAKINE, datetime.date.today().isoformat(), notu])
    print(f"  [{bilesen}] {ne}: {sonuc} {birim}  {notu}")


def listele(yol):
    """Önekteki veri dosyalarını S3 üzerinden listeler: (toplam bayt, dosya sayısı)."""
    p = spark._jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    bayt = adet = 0
    while it.hasNext():
        f = it.next()
        if f.getPath().getName().endswith(".parquet"):
            bayt += f.getLen()
            adet += 1
    return bayt, adet


def sure(fn):
    t0 = time.time()
    fn()
    return time.time() - t0


def sorgu(df):
    """Adım 6 ölçümüyle aynı sorgu: titreşim anomalisi (> 1,5) bölgeye göre."""
    return (df.filter(F.col("titresim") > 1.5)
              .groupBy("bolge")
              .agg(F.count("*").alias("anomali"), F.avg("sicaklik").alias("ort_sicaklik"))
              .collect())


# İskeletteki temizlemenin aynısı (kirli veri kararı Adım 8'de verilecek)
temiz = (spark.read.json(HAM)
         .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
         .withColumn("tarih", F.to_date("olay_zamani"))
         .dropna(subset=["olay_zamani"]).dropDuplicates()
         .cache())
print(f"temiz satır: {temiz.count():,}")

duzenler = {
    "once":  ("snappy", lambda df: df),                         # iskelet: shuffle'dan gelen 8 parça
    "sonra": ("zstd",   lambda df: df.repartition("tarih")),     # günde tek dosya
}
sira = list(duzenler.items())[::-1] if a.ters else list(duzenler.items())
for ad, (kodek, hazirla) in sira:
    hedef = f"{KOK}{ad}/"
    etiket = f"düzen {ad} ({kodek}{', günde 1 dosya' if ad == 'sonra' else ', iskelet'})"
    print(f"\n── {etiket}")
    t = sure(lambda: hazirla(temiz).write.mode("overwrite").option("compression", kodek)
             .partitionBy("tarih").parquet(hedef))
    bayt, adet = listele(hedef)
    liste = [sure(lambda: listele(hedef)) for _ in range(TEKRAR)]
    okuma = [sure(lambda: sorgu(spark.read.parquet(hedef))) for _ in range(TEKRAR)]
    if a.ters:
        etiket += " [ters sıra]"
    kaydet("Z4", f"{etiket} · dosya sayısı", 1, adet, "dosya")
    kaydet("Z4", f"{etiket} · ortalama dosya boyutu", 1, f"{bayt / adet / MB:.2f}", "MB")
    kaydet("Z2", f"{etiket} · toplam boyut", 1, f"{bayt / MB:.1f}", "MB")
    kaydet("Z4", f"{etiket} · yazma süresi", 1, f"{t:.2f}", "s")
    kaydet("Z4", f"{etiket} · klasörü listeleme süresi", TEKRAR, f"{statistics.mean(liste) * 1000:.0f}", "ms",
           "çalıştırmalar: " + " / ".join(f"{s * 1000:.0f}" for s in liste))
    kaydet("Z4", f"{etiket} · sorgu süresi", TEKRAR, f"{statistics.mean(okuma):.2f}", "s",
           "çalıştırmalar: " + " / ".join(f"{s:.2f}" for s in okuma))

with open(CSV, "a", newline="", encoding="utf-8") as f:
    csv.writer(f).writerows(satirlar)
print(f"\n✓ {len(satirlar)} ölçüm {CSV} dosyasına eklendi")
spark.stop()
