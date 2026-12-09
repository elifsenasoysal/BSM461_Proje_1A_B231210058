# -*- coding: utf-8 -*-
"""TOPLU HAT · ham JSON (S3) → temizleme → Parquet + Delta → iki toplu soru + explain().

Çalıştırma (önce toplu veri üretilmiş olmalı):
  docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --toplu 3000000 --gun 30
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot
  docker compose exec spark spark-submit is/toplu_is.py --sablon iot --bekle 300   # Spark UI: localhost:4040

İki toplu soru (tanımları is/sorgular.py):
  S1  Bölgelerin günlük sıcaklık deseni: bölge × Türkiye saati ortalama sıcaklık (eğilim)
  S2  Sensör başına anomali oranı, modeli ve kurulum yılıyla (sensör tablosuyla join; sıralama)
      + denetim: model düzeyinde oran arızalı sensörler dahil/hariç · arızalı sensörlerin gün × saat deseni
Çıktılar:
  s3a://islenmis/iot/ (Parquet, zstd, tarih=…/ günde 1 dosya) · s3a://tablolar/iot (Delta)
  s3a://islenmis/iot_karantina/ · s3a://islenmis/iot_sonuc/<soru>/
  analiz/sonuc/s1_bolge_saat.csv, s2_sensor_anomali.csv, s2_model_ayrimi.csv, s2_arizali_gun_saat.csv
  kanit/explain-1.txt (S2'nin planı) · kanit/a8-toplu.txt (özet) · kanit/kirli-veri.csv (kirli veri tablosu)
Bağlantılı haftalar: H2 (biçim) · H4 (nesne deposu) · H6–H7 (Spark, explain, join) · H9 (tablo biçimi)
"""
import argparse, csv, os, time
from pyspark.sql import SparkSession, functions as F
from sorgular import (SEMA, HAM, PARQUET, KARANTINA, SONUC, TABLO, ANOMALI_ESIK, ARIZALI_ESIK_YUZDE,
                      sensorler, temizle, s1_bolge_saat, s2_sensor_anomali, s2_model_ayrimi,
                      s2_arizali_gun_saat)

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
tekil = ham.dropDuplicates()
n_tekrar = n_ham - tekil.count()
ALANLAR = ["sensor_id", "bolge", "sicaklik", "nem", "titresim"]
bos = lambda df: df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in ALANLAR]).first()
b_ham, b_tekil = bos(ham), bos(tekil)
celiski = (ham.filter(F.col("bolge").isNotNull() & F.col("sensor_id").isNotNull())
              .join(sensor.select("sensor_id", F.col("bolge").alias("tb")), "sensor_id")
              .filter(F.col("bolge") != F.col("tb")).count())
# Kirli veri tablosu (Z10, Adım 13.2): her kusur iki aşamada sayılır. "ham" = üreticinin yazdığı satırlar
# (tekrarlar dahil, kanit/a6-olcum.txt ile aynı taban); "tekrar sonrası" = birebir tekrarlar atıldıktan sonra.
# İki sayı arasındaki fark, kendisi de tekrar eden kirli satırlardır. "Eksik alan" ve "boş değer" okumada
# ikisi de null olur; ayrımları kanit/a6-olcum.txt'de.
KARAR = {"sensor_id": "karantina (sensöre bağlanamaz)", "bolge": "düzeltildi (sensör tablosundan)",
         "sicaklik": "tutuldu (yalnız bu ölçümün ortalamasına girmez)", "nem": "tutuldu", "titresim": "tutuldu"}
tablo_kirli = [["birebir tekrar eden satır", n_tekrar, 0, n_tekrar, "biri atıldı (fazladan kopya)"]]
tablo_kirli += [[f"{c} eksik ya da boş", b_ham[c], b_tekil[c], b_tekil[c], KARAR[c]] for c in ALANLAR]
yaz("\nkirli veri tablosu:")
yaz(f"   {'kusur':<30}{'ham':>10}{'tekrar sonrası':>16}{'etkilenen':>11}   karar")
for k, h, t_, e, kr in tablo_kirli:
    yaz(f"   {k:<30}{h:>10,}{t_:>16,}{e:>11,}   {kr}")
yaz(f"   bolge'si dolu satırlarda sensör tablosuyla çelişki: {celiski} · karantina: {n_kar:,} · temiz satır: {n_temiz:,}")
with open("/kit/kanit/kirli-veri.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["kusur", "ham_satir_tekrarlar_dahil", "tekrar_sonrasi", "etkilenen", "karar"])
    w.writerows(tablo_kirli)
    w.writerow(["toplam ham satır", n_ham, n_ham - n_tekrar, "", f"temiz {n_temiz} · karantina {n_kar} · çelişki {celiski}"])

# ── 3. Parquet ─────────────────────────────────────────────────────────────
# Karar (Z4, Adım 6.4): tarih=…/ bölümlü (UTC günü), repartition("tarih") ile günde tek dosya
# (iskelet 240 × 0,19 MB üretiyordu; şimdi 30 × 1,1 MB, listeleme ~4 kat kısa). Asıl kural hedef dosya
# boyutu (~128–512 MB): bu ölçekte bir gün 1,1 MB olduğu için günde 1 dosyaya denk geliyor; gerçek ölçekte
# (günde ~21 GB Parquet) gün başına onlarca dosya olur → rapor/kararlar-A.md Karar 3.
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
os.makedirs("/kit/analiz/sonuc", exist_ok=True)


def sonuc_yaz(ad, df, goster=0):
    t0 = time.time()
    satirlar = df.collect()
    yaz(f"\n{ad}: {len(satirlar)} satır ({time.time() - t0:.2f} s)")
    with open(f"/kit/analiz/sonuc/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        w.writerows([list(r) for r in satirlar])
    sonuc = spark.createDataFrame(satirlar, df.schema)
    sonuc.write.mode("overwrite").parquet(f"{SONUC}{ad}/")
    if goster:
        yaz("   " + " · ".join(df.columns))
    for r in satirlar[:goster]:
        yaz("   " + " · ".join(str(v) for v in r))
    return sonuc, satirlar


sonuc_yaz("s1_bolge_saat", s1_bolge_saat(t))
s2_df = s2_sensor_anomali(t, sensor)
s2, s2_satir = sonuc_yaz("s2_sensor_anomali", s2_df, goster=13)
arizali = [r["sensor_id"] for r in s2_satir if r["arizali"]]
normal = [r["anomali_yuzde"] for r in s2_satir if not r["arizali"]]
yaz(f"   arızalı (oran > %{ARIZALI_ESIK_YUZDE}): {len(arizali)} sensör, %{min(r['anomali_yuzde'] for r in s2_satir if r['arizali'])}"
    f"–{max(r['anomali_yuzde'] for r in s2_satir if r['arizali'])} · öteki {len(normal)} sensör %{min(normal)}–{max(normal)}")
sonuc_yaz("s2_model_ayrimi", s2_model_ayrimi(s2), goster=5)
_, gs = sonuc_yaz("s2_arizali_gun_saat", s2_arizali_gun_saat(t, arizali))
gunluk_tepe = {}
for r in gs:
    if r["count"] > gunluk_tepe.get(r["tarih"], (0, 0))[1]:
        gunluk_tepe[r["tarih"]] = (r["utc_saat"], r["count"])
toplam_gun = {}
for r in gs:
    toplam_gun[r["tarih"]] = toplam_gun.get(r["tarih"], 0) + r["count"]
pay = [gunluk_tepe[g][1] / toplam_gun[g] for g in toplam_gun]
yaz(f"   arızalı sensörlerin anomalilerinin günün en yoğun saatindeki payı: ortalama %{100 * sum(pay) / len(pay):.1f} "
    f"(en düşük %{100 * min(pay):.1f}, {len(pay)} gün) · tepe saat günden güne değişiyor: "
    f"{len(set(v[0] for v in gunluk_tepe.values()))} farklı saat")

# ── 6. S2'nin fiziksel planı (Adım 8.2) ────────────────────────────────────
plan = spark._jvm.org.apache.spark.sql.api.python.PythonSQLUtils.explainString(
    s2_df._jdf.queryExecution(), "formatted")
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
