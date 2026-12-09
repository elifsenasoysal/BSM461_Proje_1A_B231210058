# -*- coding: utf-8 -*-
"""Adım 10.1–10.3 · Delta tablosu: iki sürüm, geçmiş (DESCRIBE HISTORY), zaman yolculuğu (versionAsOf). Z7.

  docker compose exec spark spark-submit is/a10_delta.py      (önce is/toplu_is.py çalışmış olmalı)

Tablo, toplu hattın temiz Parquet çıktısından (s3a://islenmis/iot/) kurulur ve gerçek bir günlük işletmeyi
taklit eder:
  sürüm 0 · ilk yükleme: ilk 29 gün (overwrite)
  sürüm 1 · yeni gün:    son gün eklenir (append). Günlük toplu iş her gece bir önceki günü böyle ekler.
Tablonun eski geçmişi (iskeletin her çalıştırmada yaptığı aynı içerikli overwrite'lar) silinip tablo sıfırdan
kurulur; böylece sürümlerin her birinin bir anlamı olur.

Çıktı: kanit/a10-delta.txt · kanit/olcum/olcum-A.csv'ye satırlar
"""
import csv
import datetime
import time

from pyspark.sql import SparkSession, functions as F

from sorgular import PARQUET, TABLO

spark = (SparkSession.builder.appName("a10-delta")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.parquet.compression.codec", "zstd")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
jvm = spark._jvm
fs = jvm.org.apache.hadoop.fs.Path(TABLO).getFileSystem(spark._jsc.hadoopConfiguration())
satirlar_metin = []


def yaz(s=""):
    print(s, flush=True)
    satirlar_metin.append(s)


def dosyalar(onek):
    """Önek altındaki bütün nesneler (yol, bayt); S3'te 'klasör' yok, liste özyinelemeli."""
    it = fs.listFiles(jvm.org.apache.hadoop.fs.Path(onek), True)
    sonuc = []
    while it.hasNext():
        f = it.next()
        sonuc.append((f.getPath().toString().replace(TABLO.rstrip("/") + "/", ""), f.getLen()))
    return sonuc


def ozet(df):
    r = df.agg(F.count("*").alias("n"), F.countDistinct("tarih").alias("gun"),
               F.min("tarih").alias("ilk"), F.max("tarih").alias("son")).first()
    return f"{r['n']:,} satır · {r['gun']} gün · {r['ilk']} – {r['son']}"


temiz = spark.read.parquet(PARQUET)
gunler = sorted(r["tarih"] for r in temiz.select("tarih").distinct().collect())
son_gun = gunler[-1]
yaz(f"Kaynak: {PARQUET} · {ozet(temiz)}")

# ── sıfırdan kurulum ──────────────────────────────────────────────────────
yol = jvm.org.apache.hadoop.fs.Path(TABLO)
if fs.exists(yol):
    fs.delete(yol, True)

# ── sürüm 0 · ilk yükleme ─────────────────────────────────────────────────
t0 = time.time()
(temiz.filter(F.col("tarih") < F.lit(son_gun)).repartition("tarih")
      .write.format("delta").mode("overwrite").partitionBy("tarih")
      .option("userMetadata", f"ilk yükleme: {len(gunler) - 1} gün").save(TABLO))
s0 = time.time() - t0

# ── sürüm 1 · yeni gün ────────────────────────────────────────────────────
t0 = time.time()
(temiz.filter(F.col("tarih") == F.lit(son_gun)).repartition("tarih")
      .write.format("delta").mode("append").partitionBy("tarih")
      .option("userMetadata", f"yeni gün: {son_gun}").save(TABLO))
s1 = time.time() - t0
yaz(f"\nYazma süreleri: sürüm 0 {s0:.1f} s · sürüm 1 {s1:.1f} s")

# ── 10.3 · geçmiş ─────────────────────────────────────────────────────────
yaz("\nDESCRIBE HISTORY:")
yaz("   sürüm · zaman (UTC) · işlem · kip · eklenen dosya · yazılan satır · not")
for r in (spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").orderBy("version").collect()):
    m = r["operationMetrics"] or {}
    yaz(f"   {r['version']} · {r['timestamp']:%Y-%m-%d %H:%M:%S} · {r['operation']} · "
        f"{(r['operationParameters'] or {}).get('mode')} · {m.get('numFiles')} · "
        f"{int(m.get('numOutputRows', 0)):,} · {r['userMetadata']}")

# ── 10.3 · zaman yolculuğu ───────────────────────────────────────────────
yaz("\nZaman yolculuğu:")
yaz(f"   versionAsOf 0  → {ozet(spark.read.format('delta').option('versionAsOf', 0).load(TABLO))}")
yaz(f"   versionAsOf 1  → {ozet(spark.read.format('delta').option('versionAsOf', 1).load(TABLO))}")
yaz(f"   en son (1)     → {ozet(spark.read.format('delta').load(TABLO))}")
yaz(f"   SQL: SELECT count(*) FROM delta.`{TABLO}` VERSION AS OF 0 → "
    f"{spark.sql(f'SELECT count(*) AS n FROM delta.`{TABLO}` VERSION AS OF 0').first()['n']:,}")

# ── nasıl çalışıyor: işlem günlüğü ───────────────────────────────────────
yaz("\nTablo klasörü (s3a://tablolar/iot/):")
hepsi = dosyalar(TABLO)
veri = [d for d in hepsi if d[0].endswith(".parquet")]
gunluk = sorted(d for d in hepsi if d[0].startswith("_delta_log/"))
yaz(f"   veri dosyası: {len(veri)} (tarih=…/part-….zstd.parquet) · toplam {sum(b for _, b in veri) / 1e6:.1f} MB")
for ad, b in gunluk:
    yaz(f"   {ad}  ({b:,} bayt)")
for v in (0, 1):
    log = spark.read.json(f"{TABLO}/_delta_log/{v:020d}.json")
    eylem = [c for c in ("commitInfo", "protocol", "metaData", "add", "remove") if c in log.columns]
    say = {c: log.filter(F.col(c).isNotNull()).count() for c in eylem}
    yaz(f"   {v:020d}.json eylemleri: " + " · ".join(f"{k} {n}" for k, n in say.items()))
yaz("   → Okuyucu yalnız günlükte 'add' ile kayıtlı dosyaları okur. Sürüm = günlükteki son JSON'un numarası.")

with open("/kit/kanit/a10-delta.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(satirlar_metin) + "\n")

bugun = datetime.date.today().isoformat()
MAKINE = "MacBook Air M2 16 GB · Docker 7,75 GB / 8 CPU · Spark local[*]"
with open("/kit/kanit/olcum/olcum-A.csv", "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["A", "Z7", "Delta sürüm 0 (ilk yükleme, 29 gün) yazma süresi", 1, f"{s0:.1f}", "s", MAKINE, bugun,
                "kanit/a10-delta.txt"])
    w.writerow(["A", "Z7", "Delta sürüm 1 (yeni gün, append) yazma süresi", 1, f"{s1:.1f}", "s", MAKINE, bugun,
                "kanit/a10-delta.txt"])
spark.stop()
