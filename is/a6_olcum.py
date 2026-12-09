# -*- coding: utf-8 -*-
"""Adım 6 ölçümleri · Z2 (dosya biçimi), Z4 (nesne deposu), Z10 (kirli veri sayımı).

Çalıştırma (önce toplu veri üretilmiş olmalı):
  docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --toplu 3000000 --gun 30
  docker compose exec spark spark-submit is/a6_olcum.py

Ölçer:
  1. S3'teki ham JSON ve Parquet: toplam boyut, dosya sayısı, ortalama dosya boyutu
  2. Aynı sorgunun JSON ve Parquet üzerindeki süresi (TEKRAR kez)
  3. Üç kodek (snappy, zstd, gzip): Parquet boyutu, yazma ve okuma süresi
  4. Kirli veri: eksik alan, boş değer, bozuk satır, birebir tekrar eden olay
Sonuçlar kanit/olcum/olcum-A.csv dosyasına eklenir, ayrıntı ekrana yazılır.
"""
import csv, datetime, os, re, statistics, time
from pyspark.sql import SparkSession, functions as F, types as T

TEKRAR = 3
MAKINE = "MacBook Air M2 16 GB · Docker 7,75 GB 8 CPU · Spark local[*] driver 1g"
HAM = "s3a://ham/iot/"
PARQUET = "s3a://islenmis/iot/"            # toplu_is.py'nin yazdığı (snappy, tarih=… bölümlü)
KODEK_KOK = "s3a://islenmis/iot_kodek/"
CSV = "/kit/kanit/olcum/olcum-A.csv"
ALANLAR = ["sensor_id", "bolge", "sicaklik", "nem", "titresim"]

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("sicaklik", T.DoubleType()),
    T.StructField("nem", T.DoubleType()),
    T.StructField("titresim", T.DoubleType()),
])

spark = SparkSession.builder.appName("a6-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
satirlar = []


def kaydet(bilesen, ne, kac_kez, sonuc, birim, notu=""):
    satirlar.append(["A", bilesen, ne, kac_kez, sonuc, birim, MAKINE, datetime.date.today().isoformat(), notu])
    print(f"  [{bilesen}] {ne}: {sonuc} {birim}  {notu}")


def klasor(yol):
    """S3 önekindeki dosyalar: (toplam bayt, dosya sayısı). _delta_log ve _SUCCESS gibi yan dosyalar hariç."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    bayt = adet = 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().getName()
        if ad.startswith("_") or ad.startswith("."):
            continue
        bayt += f.getLen()
        adet += 1
    return bayt, adet


def sure(fn):
    t0 = time.time()
    fn()
    return time.time() - t0


def sorgu(df):
    """Karşılaştırma sorgusu: titreşim anomalisi (> 1,5) olan ölçümleri bölgeye göre say, ortalama sıcaklık."""
    return (df.filter(F.col("titresim") > 1.5)
              .groupBy("bolge")
              .agg(F.count("*").alias("anomali"), F.avg("sicaklik").alias("ort_sicaklik"))
              .collect())


MB = 1024 * 1024

# ── 1. Boyut ve dosya sayısı ───────────────────────────────────────────────
print("\n── 1. Boyut ve dosya sayısı")
jb, jn = klasor(HAM)
pb, pn = klasor(PARQUET)
kaydet("Z2", "ham JSON toplam boyut", 1, f"{jb / MB:.1f}", "MB", f"{jn} dosya")
kaydet("Z4", "ham JSON ortalama dosya boyutu", 1, f"{jb / jn / MB:.2f}", "MB", f"{jn} dosya (günde 1)")
kaydet("Z2", "Parquet (snappy, toplu_is.py) toplam boyut", 1, f"{pb / MB:.1f}", "MB", f"{pn} dosya")
kaydet("Z4", "Parquet ortalama dosya boyutu", 1, f"{pb / pn / MB:.2f}", "MB", f"{pn} dosya, tarih=… bölümlü")
kaydet("Z2", "JSON / Parquet boyut oranı", 1, f"{jb / pb:.2f}", "kat")

# ── 2. Aynı sorgu, iki biçim ───────────────────────────────────────────────
print("\n── 2. Aynı sorgu: JSON ve Parquet")
t = sure(lambda: spark.read.json(HAM).schema)
kaydet("Z2", "JSON şema çıkarımı (şema verilmeden okuma hazırlığı)", 1, f"{t:.2f}", "s",
       "çıkarım bütün veriyi bir kez fazladan okur")
for ad, oku in [("JSON (şema elle verildi)", lambda: spark.read.schema(SEMA).json(HAM)),
                ("Parquet (snappy)", lambda: spark.read.parquet(PARQUET))]:
    sureler = [sure(lambda: sorgu(oku())) for _ in range(TEKRAR)]
    kaydet("Z2", f"sorgu süresi · {ad}", TEKRAR, f"{statistics.mean(sureler):.2f}", "s",
           "çalıştırmalar: " + " / ".join(f"{s:.2f}" for s in sureler))

# ── 3. Kodekler ────────────────────────────────────────────────────────────
print("\n── 3. Kodekler")
kaynak = spark.read.parquet(PARQUET).cache()
kaynak.count()                               # yazma süresine okuma girmesin
for kodek in ["snappy", "zstd", "gzip"]:
    hedef = f"{KODEK_KOK}{kodek}/"
    t = sure(lambda: kaynak.write.mode("overwrite").option("compression", kodek)
             .partitionBy("tarih").parquet(hedef))
    b, n = klasor(hedef)
    okuma = [sure(lambda: sorgu(spark.read.parquet(hedef))) for _ in range(TEKRAR)]
    kaydet("Z2", f"kodek {kodek} · boyut", 1, f"{b / MB:.1f}", "MB", f"{n} dosya")
    kaydet("Z2", f"kodek {kodek} · yazma süresi", 1, f"{t:.2f}", "s")
    kaydet("Z2", f"kodek {kodek} · sorgu süresi", TEKRAR, f"{statistics.mean(okuma):.2f}", "s",
           "çalıştırmalar: " + " / ".join(f"{s:.2f}" for s in okuma))
kaynak.unpersist()

# ── 4. Kirli veri ──────────────────────────────────────────────────────────
print("\n── 4. Kirli veri")
metin = spark.read.text(HAM).cache()
toplam = metin.count()
farkli = metin.distinct().count()
kaydet("Z10", "ham satır sayısı", 1, toplam, "satır")
kaydet("Z10", "birebir tekrar eden satır (toplam − farklı)", 1, toplam - farkli, "satır",
       "üretici aynı olayı ikinci kez yazıyor")
ayr = metin.select(F.from_json("value", SEMA, {"mode": "PERMISSIVE"}).alias("o"), "value")
bozuk = ayr.filter(F.col("o").isNull()).count()
kaydet("Z10", "ayrıştırılamayan (bozuk) satır", 1, bozuk, "satır")
ifadeler = []
for a in ALANLAR:
    ifadeler.append(F.sum((~F.col("value").contains(f'"{a}":')).cast("int")).alias(f"eksik_{a}"))
    ifadeler.append(F.sum(F.col("value").contains(f'"{a}": null').cast("int")).alias(f"bos_{a}"))
ifadeler.append(F.sum((~F.col("value").contains('"olay_zamani":')).cast("int")).alias("eksik_olay_zamani"))
say = metin.agg(*ifadeler).first().asDict()
toplam_eksik = sum(v for k, v in say.items() if k.startswith("eksik_"))
toplam_bos = sum(v for k, v in say.items() if k.startswith("bos_"))
kaydet("Z10", "eksik alanlı satır (anahtar hiç yok)", 1, toplam_eksik, "satır",
       ", ".join(f"{k[6:]} {v}" for k, v in say.items() if k.startswith("eksik_")))
kaydet("Z10", "boş değerli satır (anahtar var, değer null)", 1, toplam_bos, "satır",
       ", ".join(f"{k[4:]} {v}" for k, v in say.items() if k.startswith("bos_")))
kusurlu = F.lit(False)
for a in ALANLAR:
    kusurlu = kusurlu | ~F.col("value").contains(f'"{a}":') | F.col("value").contains(f'"{a}": null')
herhangi = metin.filter(kusurlu).count()
kaydet("Z10", "en az bir kusuru olan satır (eksik ya da boş)", 1, herhangi, "satır",
       f"%{100 * herhangi / toplam:.3f}")
metin.unpersist()

# ── Yaz ────────────────────────────────────────────────────────────────────
yeni = not os.path.exists(CSV) or os.path.getsize(CSV) == 0
with open(CSV, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if yeni:
        w.writerow(["kim", "bilesen", "ne", "kac_kez", "sonuc", "birim", "makine", "tarih", "not"])
    w.writerows(satirlar)
print(f"\n✓ {len(satirlar)} ölçüm {CSV} dosyasına eklendi")
spark.stop()
