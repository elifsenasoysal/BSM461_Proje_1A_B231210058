# -*- coding: utf-8 -*-
"""SERVİS DEPOSU YÜKLEMESİ — akış sonuçlarının (Delta) güncel değerleri → MongoDB.

Okunan tablolar (akis_iskelet.py --cikti s3 çıktısı):
  <kok>/s3_anomali    10 dk kayan pencere × sensör; aynı pencere sonraki batch'lerde yeni satırla güncellenir
  <kok>/s4_sessizlik  her batch'te 200 sensörün tam görüntüsü
Her iki tablonun en son sürümü okunur ve sürüm numarası belgelere yazılır.

Yazılan koleksiyonlar (veritabanı 'servis'):
  anomali_pencere  _id = "<sensor_id>|<pencere_baslangic>"; (sensör, pencere) başına en büyük batch_id'li satır
  sensor_durum     _id = sensor_id; S4'ün son batch'i + o sensörün son tam penceresi 'son_pencere' altında gömülü

Yazma _id üzerinden upsert'tir: aynı kaynağın yeniden yüklenmesi belge sayısını artırmaz. Sıra:
  1) beklenen belge sayıları Delta'dan hesaplanır; kaynak boşsa hiçbir şey yazılmadan iş durur
  2) iki koleksiyon yazılır
  3) her koleksiyonda bu yüklemenin (yukleme_id) belgeleri sayılır; beklenenle uyuşmazsa eski belgeler
     silinmeden iş hata verir
  4) yalnız denetim geçerse, bu iki koleksiyonda bu yüklemeye ait olmayan belgeler silinir
Temizlik, iki koleksiyonun yalnız servis yüklemesine ayrıldığını ve aynı anda tek yükleme işinin
çalıştığını varsayar: başka bir yazıcının belgesi de "bu yüklemeye ait olmayan" sayılır. Yazma ile silme
atomik değildir; aradaki sürede okuyucu eski ve yeni belgeleri birlikte görebilir.

Çalıştırma (MongoDB: docker compose --profile servis up -d mongo):
  docker compose exec spark spark-submit \\
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,io.delta:delta-spark_2.12:3.2.1,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \\
      is/servis_mongo_yukle.py --kok s3a://islenmis/akis/iot
(--packages, spark-defaults.conf'taki paket listesinin yerine geçtiği için listeyi bütünüyle verir.)
Bağlantılı haftalar: H8 (servis deposu, veri modeli, shard anahtarı) · H9 (Delta sürümü)
"""
import argparse
import datetime
import time

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--kok", default="s3a://islenmis/akis/iot", help="akış işinin çıktı kökü")
ap.add_argument("--mongo", default="mongodb://mongo:27017")
ap.add_argument("--veritabani", default="servis")
a = ap.parse_args()

PENCERE_KOLEKSIYONU, DURUM_KOLEKSIYONU = "anomali_pencere", "sensor_durum"
INDEKSLER = {
    PENCERE_KOLEKSIYONU: ['{"sensor_id": 1, "pencere_baslangic": -1}'],
    DURUM_KOLEKSIYONU: ['{"sessiz": 1}', '{"son_pencere.esik_asildi": 1}'],
}

spark = (SparkSession.builder.appName("servis-mongo-yukle")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
baslama = time.time()
yukleme_id = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def son_surum(yol):
    """Tablonun en son sürümü; okuma bu sürüme sabitlenir, yükleme sırasında gelen yazılar karışmaz."""
    surum = DeltaTable.forPath(spark, yol).history(1).select("version").first()[0]
    return surum, spark.read.format("delta").option("versionAsOf", surum).load(yol)


s3_yol, s4_yol = f"{a.kok}/s3_anomali", f"{a.kok}/s4_sessizlik"
s3_surum, s3_ham = son_surum(s3_yol)
s4_surum, s4_ham = son_surum(s4_yol)

# S3: (sensör, pencere) başına en büyük batch_id'li satır = pencerenin son güncellemesi.
son_guncelleme = Window.partitionBy("sensor_id", "pencere_baslangic").orderBy(F.col("batch_id").desc())
s3_son = (s3_ham.withColumn("sira", F.row_number().over(son_guncelleme))
                .filter("sira = 1").drop("sira").cache())

# S4: complete modda her batch tam görüntüdür; güncel durum en büyük batch_id'nin satırlarıdır.
s4_son_batch = s4_ham.agg(F.max("batch_id")).first()[0]
s4_son = s4_ham.filter(F.col("batch_id") == s4_son_batch).cache()

beklenen = {PENCERE_KOLEKSIYONU: s3_son.count(), DURUM_KOLEKSIYONU: s4_son.count()}
if not all(beklenen.values()):
    raise SystemExit(f"kaynak boş ({a.kok}): beklenen belge {beklenen}; yazma ve silme yapılmadı")

kaynak = F.struct(F.lit(a.kok).alias("kok"), F.lit(s3_surum).alias("s3_delta_surumu"),
                  F.lit(s4_surum).alias("s4_delta_surumu"), F.lit(s4_son_batch).alias("s4_batch_id"))

pencereler = (s3_son.select(
    F.concat_ws("|", "sensor_id", F.date_format("pencere_baslangic", "yyyy-MM-dd'T'HH:mm:ss'Z'")).alias("_id"),
    "sensor_id", "pencere_baslangic", "pencere_bitis", "olay", "olcum", "anomali", "oran", "esik_asildi",
    "batch_id", F.lit(yukleme_id).alias("yukleme_id"), kaynak.alias("kaynak")))

# Son tam pencere: bitişi S4'ün referans olay zamanını (bütün sensörlerin en son olay zamanı) geçmeyen en
# geç pencere. Daha geç başlayan pencereler henüz birkaç dakikalık veri içerir; oranları alarm için erkendir.
referans = s4_son.agg(F.max("referans_olay_zamani")).first()[0]
son_tam = Window.partitionBy("sensor_id").orderBy(F.col("pencere_baslangic").desc())
son_pencere = (s3_son.filter(F.col("pencere_bitis") <= F.lit(referans))
                     .withColumn("sira", F.row_number().over(son_tam)).filter("sira = 1")
                     .select("sensor_id", F.struct("pencere_baslangic", "pencere_bitis", "olcum", "anomali",
                                                   "oran", "esik_asildi").alias("son_pencere")))

durumlar = (s4_son.join(son_pencere, "sensor_id", "left")
                  .select(F.col("sensor_id").alias("_id"), "son_olay_zamani", "son_kafka_zamani",
                          "referans_olay_zamani", "geride_sn", "sessiz", "son_pencere", "batch_id",
                          F.lit(yukleme_id).alias("yukleme_id"), kaynak.alias("kaynak")))


def mongoya_yaz(df, koleksiyon):
    # Bağlayıcının varsayılanı: _id eşleşirse belgeyi değiştir, yoksa ekle (replace + upsert).
    (df.write.format("mongodb").mode("append")
       .option("connection.uri", a.mongo).option("database", a.veritabani)
       .option("collection", koleksiyon).save())


mongoya_yaz(pencereler, PENCERE_KOLEKSIYONU)
mongoya_yaz(durumlar, DURUM_KOLEKSIYONU)

# Silme, indeks ve sayım bağlayıcının kendi Java sürücüsüyle (aynı JVM) yapılır.
jvm = spark._jvm
Belge = jvm.org.bson.Document
istemci = jvm.com.mongodb.client.MongoClients.create(a.mongo)
vt = istemci.getDatabase(a.veritabani)
bu_yukleme = Belge.parse(f'{{"yukleme_id": "{yukleme_id}"}}')
yazilan = {kol: vt.getCollection(kol).countDocuments(bu_yukleme) for kol in INDEKSLER}
if yazilan != beklenen:
    istemci.close()
    raise SystemExit(f"yükleme {yukleme_id}: bu yüklemenin belgesi {yazilan} ≠ beklenen {beklenen}; "
                     "eski belgeler silinmedi")

silinen, sayilar, indeks_listesi = {}, {}, {}
for koleksiyon, indeksler in INDEKSLER.items():
    k = vt.getCollection(koleksiyon)
    silinen[koleksiyon] = k.deleteMany(Belge.parse(f'{{"yukleme_id": {{"$ne": "{yukleme_id}"}}}}')).getDeletedCount()
    for indeks in indeksler:
        k.createIndex(Belge.parse(indeks))
    sayilar[koleksiyon] = k.countDocuments()
    indeks_listesi[koleksiyon] = [i.toJson() for i in k.listIndexes().into(jvm.java.util.ArrayList())]
istemci.close()

s3_ham_satir, s4_ham_satir = s3_ham.count(), s4_ham.count()
gomulu = durumlar.filter(F.col("son_pencere").isNotNull()).count()
sure = time.time() - baslama


def satir(ad, delta, mongo):
    return f"  {ad:<44}{delta:>10}{mongo:>10}   {'eşit' if delta == mongo else 'FARKLI'}"


P, D = PENCERE_KOLEKSIYONU, DURUM_KOLEKSIYONU
print(f"""
SERVİS YÜKLEMESİ · {yukleme_id}
kök                {a.kok}
s3_anomali         Delta sürümü {s3_surum} · ham satır {s3_ham_satir}
s4_sessizlik       Delta sürümü {s4_surum} · ham satır {s4_ham_satir} · son batch_id {s4_son_batch}
referans olay zamanı (son tam pencere sınırı)  {referans}
hedef              {a.mongo} · veritabanı {a.veritabani}

  {'karşılaştırma':<44}{'Delta':>10}{'MongoDB':>10}
{satir("S3 (sensör, pencere) anahtarı ↔ anomali_pencere", beklenen[P], sayilar[P])}
{satir("S4 son batch sensörü ↔ sensor_durum", beklenen[D], sayilar[D])}
  silme öncesi denetim (bu yüklemenin belgesi = beklenen): anomali_pencere {yazilan[P]} · sensor_durum {yazilan[D]}
  son_pencere gömülü sensör: {gomulu} / {beklenen[D]}
  eski yüklemeden silinen belge: anomali_pencere {silinen[P]} · sensor_durum {silinen[D]}
  indeksler:""")
for kol, liste in indeks_listesi.items():
    print(f"    {kol}: " + " · ".join(liste))
print(f"  yükleme süresi (Spark oturumu açıldıktan sonra): {sure:.1f} s")
spark.stop()
