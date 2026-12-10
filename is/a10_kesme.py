# -*- coding: utf-8 -*-
"""Adım 10.4 · atomik yazma deneyi: yazma işini yarıda kes, tablo bozuluyor mu? Delta ↔ çıplak Parquet. Z7, Z4.

Bu betik deneyin Spark tarafı; kesmeyi is/a10_kesme.sh yapar (Ctrl+C ile aynı sinyal, SIGINT).

  spark-submit is/a10_kesme.py --hazirla              çıplak Parquet deney klasörüne sağlam bir kopya yazar
  spark-submit is/a10_kesme.py --yaz delta|parquet    toplu işin yazmasını baştan yapar (ham JSON → temizle →
                                                      overwrite). Kesilecek iş bu.
  spark-submit is/a10_kesme.py --kontrol delta|parquet   kesmeden sonra hedefin durumunu yazar
                                                      → kanit/a10-kesme-<hedef>.txt

Hedefler:
  delta    s3a://tablolar/iot            (is/a10_delta.py'nin kurduğu tablo; sürüm 0 ve 1 var)
  parquet  s3a://islenmis/iot_kesme/     (deney için ayrı klasör; asıl Parquet çıktısına dokunulmaz)
"""
import argparse
import time

from pyspark.sql import SparkSession, functions as F

from sorgular import SEMA, HAM, PARQUET, TABLO, sensorler, temizle

KESME_PARQUET = "s3a://islenmis/iot_kesme/"
HEDEF = {"delta": TABLO, "parquet": KESME_PARQUET}

ap = argparse.ArgumentParser()
g = ap.add_mutually_exclusive_group(required=True)
g.add_argument("--hazirla", action="store_true")
g.add_argument("--yaz", choices=HEDEF)
g.add_argument("--kontrol", choices=HEDEF)
arg = ap.parse_args()

spark = (SparkSession.builder.appName("a10-kesme")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.parquet.compression.codec", "zstd")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
jvm = spark._jvm


def nesneler(onek):
    yol = jvm.org.apache.hadoop.fs.Path(onek)
    fs = yol.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(yol):
        return []
    it, sonuc = fs.listFiles(yol, True), []
    while it.hasNext():
        f = it.next()
        sonuc.append((f.getPath().toString()[len(onek.rstrip("/")) + 1:], f.getLen()))
    return sonuc


def ozet(df):
    r = df.agg(F.count("*").alias("n"), F.countDistinct("tarih").alias("gun")).first()
    return f"{r['n']:,} satır · {r['gun']} gün"


if arg.hazirla:
    spark.read.parquet(PARQUET).repartition("tarih").write.mode("overwrite").partitionBy("tarih").parquet(KESME_PARQUET)
    n = nesneler(KESME_PARQUET)
    print(f"Hazır: {KESME_PARQUET} · {ozet(spark.read.parquet(KESME_PARQUET))} · "
          f"{sum(a.endswith('.parquet') for a, _ in n)} dosya · _SUCCESS {'var' if any(a == '_SUCCESS' for a, _ in n) else 'yok'}")

elif arg.yaz:
    # toplu_is.py'nin yazmasıyla aynı yol: ham JSON → temizle → tarih bölümlü overwrite. Milyonlarca satır,
    # böylece yazma kesilecek kadar uzun sürüyor (yönerge 10.4).
    temiz, _ = temizle(spark.read.schema(SEMA).json(HAM), sensorler(spark))
    df = temiz.drop("bolge_duzeltildi", "tr_saat").repartition("tarih").write.mode("overwrite").partitionBy("tarih")
    hc = spark._jsc.hadoopConfiguration()
    print("S3A yeniden deneme ayarları: " + " · ".join(
        f"{k}={hc.get(k)}" for k in ("fs.s3a.attempts.maximum", "fs.s3a.retry.limit", "fs.s3a.retry.interval",
                                     "fs.s3a.connection.establish.timeout", "fs.s3a.connection.timeout")), flush=True)
    print(f"YAZMA BAŞLADI {time.time():.3f} → {HEDEF[arg.yaz]}", flush=True)
    if arg.yaz == "delta":
        df.format("delta").option("userMetadata", "kesme deneyi: baştan yazma").save(TABLO)
    else:
        df.parquet(KESME_PARQUET)
    print(f"YAZMA BİTTİ {time.time():.3f} (kesilmedi!)", flush=True)

else:
    h = arg.kontrol
    n = nesneler(HEDEF[h])
    satir = [f"Kesmeden sonra · {HEDEF[h]}"]
    if h == "delta":
        gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").orderBy("version").collect()
        satir.append("   DESCRIBE HISTORY: " + " · ".join(f"sürüm {r['version']} {r['operation']} ({r['userMetadata']})"
                                                         for r in gecmis))
        guncel = spark.read.format("delta").load(TABLO)
        okunan = {p.split("/iot/", 1)[1] for p in guncel.inputFiles()}
        # Günlükte herhangi bir sürümde 'add' ile kaydedilmiş dosyalar: eski sürümlerin dosyaları da burada
        # (zaman yolculuğu bunları okur). Hiçbir sürümde kaydı olmayan dosya = yarıda kalan bir işin yazdığı.
        log = spark.read.json(f"{TABLO}/_delta_log/*.json")
        kayitli = ({r["p"] for r in log.filter(F.col("add").isNotNull()).select(F.col("add.path").alias("p")).collect()}
                   if "add" in log.columns else set())
        kayitli = {jvm.java.net.URLDecoder.decode(p, "UTF-8") for p in kayitli}
        veri = [(a, b) for a, b in n if a.endswith(".parquet")]
        eski = [(a, b) for a, b in veri if a in kayitli and a not in okunan]
        yetim = [(a, b) for a, b in veri if a not in kayitli]
        satir.append(f"   okunan tablo (en son sürüm): {ozet(guncel)}")
        satir.append(f"   klasörde {len(veri)} veri dosyası · en son sürümün okuduğu {len(okunan)} · "
                     f"eski sürümlerin dosyası (zaman yolculuğu için duruyor) {len(eski)} · "
                     f"hiçbir sürümde kaydı olmayan, yarıda kalan işlerin yazdığı {len(yetim)} dosya "
                     f"({sum(b for _, b in yetim) / 1e6:.1f} MB)")
        satir.append("   _delta_log: " + ", ".join(a.split("/")[-1] for a, _ in sorted(n) if a.startswith("_delta_log/")))
        satir.append("   → yarıda kalan işin dosyaları klasörde ama günlüğe commit edilmedi; okuyucu onları görmez.")
    else:
        son = [(a, b) for a, b in n if a.endswith(".parquet") and "_temporary" not in a]
        gecici = [(a, b) for a, b in n if "_temporary" in a]
        satir.append(f"   son konumda veri dosyası: {len(son)} · _temporary altında: {len(gecici)} nesne · "
                     f"_SUCCESS {'var' if any(a == '_SUCCESS' for a, _ in n) else 'YOK'}")
        try:
            satir.append(f"   spark.read.parquet → {ozet(spark.read.parquet(KESME_PARQUET))}")
        except Exception as e:  # noqa: BLE001 · okunamıyorsa hatanın kendisi kanıt
            satir.append(f"   spark.read.parquet → HATA: {str(e).splitlines()[0][:160]}")
    print("\n".join(satir))
    import os
    dosya = os.environ.get("KAYIT", f"kanit/a10-kesme-{h}.txt")
    with open(f"/kit/{dosya}", "a", encoding="utf-8") as f:
        f.write("\n".join(satir) + "\n")
spark.stop()
