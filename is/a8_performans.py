# -*- coding: utf-8 -*-
"""Adım 8.4 · performans kararı, ölçümlü (Z5): S2'deki join stratejisi.

  A · broadcast hash join  (sensör tablosu küçük: 200 satır, ~8 KB → her makineye kopyalanır; kodda açık ipucu)
  B · sort-merge join      (ipucu yok + autoBroadcastJoinThreshold = -1: iki taraf da sensor_id'ye göre shuffle)

Aynı sorgu (is/sorgular.py s2_sensor_anomali), aynı veri. Önce bir ısınma turu (sayılmaz), sonra TUR kez
A ve B sırası her turda değiştirilerek çalıştırılır (ısınma ve önbellek etkisi iki tarafa eşit dağılsın).
Her çalıştırmada plandaki join türü ve Exchange sayısı da kaydedilir.

  docker compose exec spark spark-submit is/a8_performans.py
"""
import csv, datetime, re, statistics, time
from pyspark.sql import SparkSession, functions as F
from sorgular import PARQUET, sensorler, s2_sensor_anomali

TUR = 5
MAKINE = "MacBook Air M2 16 GB · Docker 7,75 GB 8 CPU · Spark local[*] driver 1g"
CSV = "/kit/kanit/olcum/olcum-A.csv"
VARSAYILAN_ESIK = "10485760"   # Spark'ın varsayılanı: 10 MB altındaki tablo broadcast edilir

spark = SparkSession.builder.appName("a8-performans").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
sensor = sensorler(spark).cache()
sensor.count()

DENEMELER = {"A · broadcast": (True, VARSAYILAN_ESIK), "B · sort-merge": (False, "-1")}


def kur(ad):
    yayin, esik = DENEMELER[ad]
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    return s2_sensor_anomali(spark.read.parquet(PARQUET), sensor, yayin=yayin)


def calistir(ad):
    df = kur(ad)
    t0 = time.time()
    df.collect()
    sure = time.time() - t0
    # Plan ağacı çalıştırmadan önceki hâliyle sayılır (AQE'nin çalışma sonrası metni ilk ve son planı birlikte
    # içerir, Exchange'ler iki kez sayılırdı). BroadcastExchange ayrı: küçük tablonun kopyalanması.
    agac = spark._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(
        kur(ad)._jdf.queryExecution(), "formatted").split("\n\n")[0]
    join = re.findall(r"(BroadcastHashJoin|SortMergeJoin)", agac)
    exchange = len(re.findall(r"(?<!Broadcast)Exchange \(", agac))
    return sure, (join[0] if join else "?"), exchange


calistir("A · broadcast")                     # ısınma: JVM, S3 bağlantıları, sensör önbelleği
calistir("B · sort-merge")
sureler = {ad: [] for ad in DENEMELER}
bilgi = {}
for tur in range(TUR):
    sira = list(DENEMELER) if tur % 2 == 0 else list(DENEMELER)[::-1]
    for ad in sira:
        s, j, e = calistir(ad)
        sureler[ad].append(s)
        bilgi[ad] = (j, e)

# B'nin planını da kanıt olarak sakla (A'nınki kanit/explain-1.txt)
plan_b = spark._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(
    kur("B · sort-merge")._jdf.queryExecution(), "formatted")
with open("/kit/kanit/explain-2-sortmerge.txt", "w", encoding="utf-8") as f:
    f.write(plan_b)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", VARSAYILAN_ESIK)

satirlar, cikti = [], [f"S2 join stratejisi · {TUR} tur, sıra her turda değişiyor (ısınma turu sayılmadı)"]
for ad, ss in sureler.items():
    j, e = bilgi[ad]
    ort, med = statistics.mean(ss), statistics.median(ss)
    cikti.append(f"   {ad:<16} ortalama {ort:.2f} s · ortanca {med:.2f} s · {j} · {e} Exchange "
                 f"· çalıştırmalar: {' / '.join(f'{s:.2f}' for s in ss)}")
    satirlar.append(["A", "Z5", f"S2 süresi · {ad} ({j}, {e} Exchange)", TUR, f"{ort:.2f}", "s",
                     MAKINE, datetime.date.today().isoformat(),
                     f"ortanca {med:.2f} · çalıştırmalar: " + " / ".join(f"{s:.2f}" for s in ss)])
a_ort = statistics.mean(sureler["A · broadcast"])
b_ort = statistics.mean(sureler["B · sort-merge"])
cikti.append(f"   fark: sort-merge broadcast'ten {b_ort / a_ort:.2f} kat uzun ({b_ort - a_ort:+.2f} s)")
metin = "\n".join(cikti)
print(metin)
with open("/kit/kanit/a8-performans.txt", "w", encoding="utf-8") as f:
    f.write(metin + "\n")
with open(CSV, "a", newline="", encoding="utf-8") as f:
    csv.writer(f).writerows(satirlar)
spark.stop()
