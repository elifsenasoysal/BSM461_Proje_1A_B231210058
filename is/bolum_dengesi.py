# -*- coding: utf-8 -*-
"""Bölüm dengesi: aday bölüm anahtarlarının 8 bölüme dağılımı ve Kafka konusunun mevcut dağılımı.

İki alt komut, iki ayrı ölçüm:

  anahtar  Toplu veride (s3a://ham/iot/) aday anahtarlar 8 bölüme dağıtılır. Her aday için iki dağıtım:
             Spark  : repartition(8, anahtar), bölüm = pmod(murmur3 hash(anahtar), 8)
             Kafka  : üreticinin istemcisi librdkafka'nın varsayılan bölümleyicisi (consistent_random),
                      bölüm = crc32(anahtar baytları) % 8. Toplu verinin Kafka kaydı olmadığı için anahtar,
                      üreticinin akışta yazacağı bayttır (sensor_id metni, UTF-8). Formülün doğruluğu
                      `kafka` alt komutuyla gerçek konuda sınanır.
           Ayrıca olay zamanının UTC saatine göre saatlik denge ve tekrarın S2 sonucuna etkisi ölçülür.
  kafka    Mevcut konudaki gerçek bölüm dağılımı; kayıtların gerçek mesaj anahtarıyla crc32 sınaması.

Kullanım (repo kökünde):
  docker compose exec spark spark-submit is/bolum_dengesi.py anahtar --makine "<makine>"
  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler --time -2
  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler --time -1
  docker compose exec spark spark-submit is/bolum_dengesi.py kafka --baslangic 0:<o>,1:<o>,2:<o> \
      --bitis 0:<o>,1:<o>,2:<o> --makine "<makine>"

Toplu veri, A'nın ölçümlerindeki kümeyle aynı olmalıdır (is/toplu_veri_yeniden_uret.py --uretim-gunu
2026-12-09). Ham ve temiz satır sayısı beklenenden farklıysa `anahtar` ölçüm yapmadan durur.
Özet satırlar kanit/olcum/olcum-B.csv'ye eklenir; aynı satır zaten varsa yeniden eklenmez.
"""
import argparse, csv, datetime, json, statistics, sys

from pyspark.sql import SparkSession, functions as F

from akis_gecikme_olcumu import csv_ekle, ondalik, ofsetler
from sorgular import HAM, SEMA, sensorler, temizle, s2_sensor_anomali

BOLUM_SAYISI = 8
# tarih = to_date(olay_zamani), oturum saat dilimi UTC (temizle()); ham klasörlerindeki tarih= ile aynı gün.
ADAYLAR = [
    ("sensor_id", ("sensor_id",)),
    ("bolge", ("bolge",)),
    ("tarih", ("tarih",)),
    ("bolge+tarih", ("bolge", "tarih")),
    ("bolge+sensor_id", ("bolge", "sensor_id")),
    ("tarih+sensor_id", ("tarih", "sensor_id")),
]
# Sıcak nokta çözümü: anahtara sensor_id eklenir (bileşik anahtar); önce → sonra aynı veride.
COZUMLER = [("bolge", "bolge+sensor_id"), ("tarih", "tarih+sensor_id")]
A_S2_CSV = "/kit/analiz/sonuc/s2_sensor_anomali.csv"


def sayi(n):
    return f"{n:,}".replace(",", ".")


def zaman_damgasi():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def spark_oturumu(ad):
    spark = (SparkSession.builder.appName(ad)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ── Dağılım hesabı (Spark'tan bağımsız) ────────────────────────────────────
def dagilim(sayilar):
    """sayilar: bölüm numarası → kayıt sayısı. Boş bölümler 0 sayılır."""
    dizi = [sayilar.get(b, 0) for b in range(BOLUM_SAYISI)]
    toplam = sum(dizi)
    ortalama = toplam / BOLUM_SAYISI
    return {"dizi": dizi, "toplam": toplam, "en_dolu": max(dizi), "en_az": min(dizi),
            "oran": max(dizi) / ortalama if toplam else None, "bos": dizi.count(0)}


def saatlik_ozet(saat_bolum):
    """saat_bolum: (saat, bölüm) → sayı. Her saat kendi içinde 8 bölüme dağıtılmış sayılır."""
    saatler = {}
    for (saat, bolum), n in saat_bolum.items():
        saatler.setdefault(saat, {})[bolum] = n
    ozet = {s: dagilim(b) for s, b in saatler.items()}
    oranlar = sorted(o["oran"] for o in ozet.values())
    dolu = [BOLUM_SAYISI - o["bos"] for o in ozet.values()]
    en_kotu = max(ozet, key=lambda s: (ozet[s]["oran"], s))
    return {"saat_sayisi": len(ozet), "oran_ortanca": statistics.median(oranlar),
            "oran_en_buyuk": oranlar[-1], "oran_en_kucuk": oranlar[0],
            "dolu_ortanca": statistics.median(dolu), "dolu_en_az": min(dolu), "dolu_en_cok": max(dolu),
            "en_kotu_saat": en_kotu, "en_kotu": ozet[en_kotu]}


# ── anahtar ────────────────────────────────────────────────────────────────
def kafka_anahtari(sutunlar):
    parcalar = [F.date_format(c, "yyyy-MM-dd") if c == "tarih" else F.col(c) for c in sutunlar]
    return parcalar[0] if len(parcalar) == 1 else F.concat_ws("|", *parcalar)


def bolum_ifadeleri(sutunlar):
    return {
        "spark": F.pmod(F.hash(*sutunlar), F.lit(BOLUM_SAYISI)),
        "kafka": F.pmod(F.crc32(F.encode(kafka_anahtari(sutunlar), "UTF-8")), F.lit(BOLUM_SAYISI)),
    }


def anahtar_olc(spark, beklenen_ham, beklenen_temiz):
    kaynak = spark.read.schema(SEMA).json(HAM)
    dosya_sayisi = len(kaynak.inputFiles())          # önbelleğe almadan önce: önbellekteki planda dosya listesi yok
    ham = kaynak.cache()
    sensor = sensorler(spark).cache()
    veri = {"ham": ham.count(), "dosya": dosya_sayisi}
    temiz, karantina = temizle(ham, sensor)
    temiz = temiz.withColumn("saat", F.date_trunc("hour", "olay_zamani")).cache()
    veri["temiz"], veri["karantina"] = temiz.count(), karantina.count()
    aralik = temiz.agg(F.min("olay_zamani"), F.max("olay_zamani"), F.min("tarih"), F.max("tarih"),
                       F.countDistinct("tarih"), F.countDistinct("saat")).first()
    veri.update(zaman_ilk=str(aralik[0]), zaman_son=str(aralik[1]), tarih_ilk=str(aralik[2]),
                tarih_son=str(aralik[3]), gun=aralik[4], saat=aralik[5])
    # Spark klasör adındaki tarih=… değerini ham veriye bölüm sütunu olarak ekler (temizle() bunu
    # to_date(olay_zamani) ile değiştirir). İkisinin aynı gün olduğu burada sayılır.
    veri["klasorle_farkli_tarih"] = ham.filter(
        ~F.col("tarih").eqNullSafe(F.to_date(F.to_timestamp("olay_zamani")))).count()
    if veri["ham"] != beklenen_ham or veri["temiz"] != beklenen_temiz:
        return veri, None, None

    adaylar = {}
    for ad, sutunlar in ADAYLAR:
        anahtarlar = temiz.groupBy(*sutunlar).count()
        a = anahtarlar.agg(F.count("*").alias("n"), F.max("count").alias("en")).first()
        sonuc = {"anahtar_sayisi": a["n"], "en_buyuk": a["en"], "pay": 100 * a["en"] / veri["temiz"],
                 "esit_pay": 100 / a["n"]}
        for tur, ifade in bolum_ifadeleri(sutunlar).items():
            saat_bolum = {(r["saat"], r["b"]): r["count"]
                          for r in temiz.groupBy("saat", ifade.alias("b")).count().collect()}
            toplam = {}
            for (_, b), n in saat_bolum.items():
                toplam[b] = toplam.get(b, 0) + n
            sonuc[tur] = dagilim(toplam)
            sonuc[tur + "_saatlik"] = saatlik_ozet(saat_bolum)
        gercek = {r["b"]: r["count"] for r in
                  temiz.repartition(BOLUM_SAYISI, *sutunlar).groupBy(F.spark_partition_id().alias("b")).count().collect()}
        sonuc["repartition_ayni"] = dagilim(gercek)["dizi"] == sonuc["spark"]["dizi"]
        adaylar[ad] = sonuc

    # Tekrarın etkisi: iki çalıştırmada yalnız tekrar ayıklama değişir. Satırlara benzersiz kimlik
    # eklenince temizle()'deki dropDuplicates hiçbir satırı birebir aynı bulmaz; geri kalan adımlar aynıdır.
    tekrarli, _ = temizle(ham.withColumn("_satir_kimligi", F.monotonically_increasing_id()), sensor)
    tekrarli = tekrarli.drop("_satir_kimligi").cache()
    tekrar = {"tekrarli_temiz": tekrarli.count(),
              "ayiklanmis": s2_satirlari(s2_sensor_anomali(temiz, sensor)),
              "ayiklanmamis": s2_satirlari(s2_sensor_anomali(tekrarli, sensor))}
    with open(A_S2_CSV, newline="", encoding="utf-8") as f:
        tekrar["a_csv"] = {r["sensor_id"]: (int(r["olcum"]), int(r["anomali"])) for r in csv.DictReader(f)}
    return veri, adaylar, tekrar


def s2_satirlari(df):
    return {r["sensor_id"]: (r["olcum"], r["anomali"], r["anomali_yuzde"], r["arizali"]) for r in df.collect()}


def tekrar_karsilastir(t):
    ayik, ham = t["ayiklanmis"], t["ayiklanmamis"]
    ortak = sorted(set(ayik) & set(ham))
    # anomali_yuzde, S2 işlevinin çıktısıdır ve 3 ondalığa yuvarlanmıştır; tam oran ölçüm ve anomali sayısından.
    fark = {s: ham[s][2] - ayik[s][2] for s in ortak}
    en_fark = max(ortak, key=lambda s: (abs(fark[s]), s))
    tam = lambda v: 100 * v[1] / v[0]
    fark_tam = {s: tam(ham[s]) - tam(ayik[s]) for s in ortak}
    en_fark_tam = max(ortak, key=lambda s: (abs(fark_tam[s]), s))
    sirala = lambda d: [s for s, _ in sorted(d.items(), key=lambda kv: (-kv[1][2], kv[0]))]
    toplam = lambda d, i: sum(v[i] for v in d.values())
    return {
        "sensor": (len(ayik), len(ham)),
        "olcum": (toplam(ayik, 0), toplam(ham, 0)),
        "anomali": (toplam(ayik, 1), toplam(ham, 1)),
        "olcum_degisen": sum(ayik[s][0] != ham[s][0] for s in ortak),
        "anomali_degisen": sum(ayik[s][1] != ham[s][1] for s in ortak),
        "oran_degisen": sum(fark[s] != 0 for s in ortak),
        "en_fark_sensor": en_fark, "en_fark": fark[en_fark],
        "en_fark_degerler": (ayik[en_fark][2], ham[en_fark][2]),
        "oran_degisen_tam": sum(fark_tam[s] != 0 for s in ortak),
        "en_fark_tam_sensor": en_fark_tam, "en_fark_tam": fark_tam[en_fark_tam],
        "arizali": (sorted(s for s in ayik if ayik[s][3]), sorted(s for s in ham if ham[s][3])),
        "ilk10": (sirala(ayik)[:10], sirala(ham)[:10]),
        "a_csv_ayni": {s: v[:2] for s, v in ayik.items()} == t["a_csv"],
    }


def dizi_metni(d):
    return " · ".join(sayi(n) for n in d["dizi"])


def anahtar_raporu(veri, adaylar, tekrar, beklenen_ham, beklenen_temiz, makine, olcum_ani):
    esit = lambda a, b: "aynı" if a == b else "FARKLI"
    s = ["Bölüm dengesi: aday anahtarların 8 bölüme dağılımı ve tekrarın S2 sonucuna etkisi",
         f"Ölçüm anı: {olcum_ani}", f"Makine: {makine}", "",
         "── Veri",
         f"  kaynak: {HAM} ({veri['dosya']} dosya) · üretim: is/toplu_veri_yeniden_uret.py --uretim-gunu 2026-12-09",
         f"  ham satır: {sayi(veri['ham'])} (beklenen {sayi(beklenen_ham)}, kanit/a8-toplu.txt: {esit(veri['ham'], beklenen_ham)})",
         f"  temiz satır: {sayi(veri['temiz'])} (beklenen {sayi(beklenen_temiz)}: {esit(veri['temiz'], beklenen_temiz)})"
         f" · karantina: {sayi(veri['karantina'])} · temizleme: is/sorgular.py temizle()",
         f"  olay_zamani: {veri['zaman_ilk']} … {veri['zaman_son']} (UTC)",
         f"  tarih: {veri['tarih_ilk']} … {veri['tarih_son']} · {veri['gun']} gün · olay saati: {veri['saat']}",
         "  tarih alanı: to_date(olay_zamani), oturum saat dilimi UTC (temizle()). Türkiye günü değil.",
         f"  ham klasör adındaki tarih= ile to_date(olay_zamani) farklı olan satır: {sayi(veri['klasorle_farkli_tarih'])}"
         " (çözülemeyen olay_zamani da farklı sayılır)"]
    if adaylar is None:
        s += ["", "Satır sayısı beklenenden farklı: veri A'nın kümesi değil, ölçüm yapılmadı."
              " Rapor ve CSV yazılmaz."]
        return "\n".join(s) + "\n"

    s += ["", "── Ölçüm tanımları",
          "  en büyük anahtarın payı = en çok satırı olan anahtarın satırı ÷ temiz satır (eşit dağılımda 1 ÷ anahtar sayısı)",
          f"  en dolu ÷ ortalama = en dolu bölümün satırı ÷ (temiz satır ÷ {BOLUM_SAYISI}); 1,00 tam denge, {BOLUM_SAYISI},00 hepsi tek bölümde",
          "  bileşik anahtar: Spark iki sütunun birlikte hash'ini alır; Kafka anahtarı \"değer1|değer2\" metni (varsayımsal)",
          "  bolge+sensor_id: bolge sensörden belirlendiği için anahtar sayısı sensor_id ile aynıdır; değişen hash girdisidir", ""]

    def tablo(baslik, tur, aciklama):
        satir = [f"── {baslik}", f"  {aciklama}",
                 f"  {'aday':<17}{'anahtar':>8}{'en büyük anahtar':>19}{'en dolu ÷ ort':>15}{'boş bölüm':>11}   bölüm başına satır (0…7)"]
        for ad, _ in ADAYLAR:
            a = adaylar[ad]
            d = a[tur]
            satir.append(f"  {ad:<17}{a['anahtar_sayisi']:>8}{'%' + ondalik(a['pay'], 2) + ' (%' + ondalik(a['esit_pay'], 2) + ')':>19}"
                         f"{ondalik(d['oran'], 2):>15}{d['bos']:>11}   {dizi_metni(d)}")
        return satir + [""]

    s += tablo("1. Spark, 8 bölüm", "spark", "repartition(8, anahtar); bölüm numarası spark_partition_id()")
    s.append("  pmod(hash(anahtar), 8) ile repartition sonrası spark_partition_id() sayıları: " +
             ", ".join(f"{ad} {'aynı' if adaylar[ad]['repartition_ayni'] else 'FARKLI'}" for ad, _ in ADAYLAR))
    s.append("")
    s += tablo("2. Kafka için hesaplanan 8 bölüm", "kafka",
               "crc32(anahtar baytları, UTF-8) % 8 (librdkafka consistent_random); gerçek konudaki sınama: kanit/kafka-bolum-dagilimi.txt")

    s.append("── 3. Sıcak nokta çözümü: anahtara sensor_id eklemek (önce → sonra, en dolu ÷ ortalama)")
    for once, sonra in COZUMLER:
        for tur, ad in (("spark", "Spark"), ("kafka", "Kafka hesap")):
            o, n = adaylar[once][tur], adaylar[sonra][tur]
            s.append(f"  {once} → {sonra} · {ad:<11}: {ondalik(o['oran'], 2)} → {ondalik(n['oran'], 2)} · "
                     f"boş bölüm {o['bos']} → {n['bos']}")
        so, ss = adaylar[once]["spark_saatlik"], adaylar[sonra]["spark_saatlik"]
        s.append(f"  {once} → {sonra} · Spark saatlik ortanca: {ondalik(so['oran_ortanca'], 2)} → {ondalik(ss['oran_ortanca'], 2)}")
    s.append("")

    s += ["── 4. Saatlik denge (olay_zamani'nin UTC saati; her saat kendi içinde 8 bölüme)",
          "  Satırlar olay_zamani'nin UTC saatine göre gruplanır; her saatin satırları aynı bölüm işleviyle 8 bölüme",
          "  dağıtılır. Toplam dağılım 30 günü birlikte sayar; bu tablo aynı olay saatindeki satırların bölümlere dağılımıdır.",
          f"  {'aday':<17}{'dağıtım':<13}{'saat':>5}{'en dolu ÷ ort: ortanca':>24}{'en küçük':>10}{'en büyük':>10}"
          f"{'dolu bölüm: ortanca':>21}{'en az':>7}{'en çok':>8}"]
    for ad, _ in ADAYLAR:
        for tur, etiket in (("spark", "Spark"), ("kafka", "Kafka hesap")):
            h = adaylar[ad][tur + "_saatlik"]
            s.append(f"  {ad:<17}{etiket:<13}{h['saat_sayisi']:>5}{ondalik(h['oran_ortanca'], 2):>24}"
                     f"{ondalik(h['oran_en_kucuk'], 2):>10}{ondalik(h['oran_en_buyuk'], 2):>10}"
                     f"{ondalik(h['dolu_ortanca'], 1):>21}{h['dolu_en_az']:>7}{h['dolu_en_cok']:>8}")
    s.append("  En dengesiz saat (Spark), bölüm başına satır:")
    for ad, _ in ADAYLAR:
        h = adaylar[ad]["spark_saatlik"]
        s.append(f"    {ad:<17}{str(h['en_kotu_saat'])[:16]}  {dizi_metni(h['en_kotu'])}")
    s.append("")

    k = tekrar_karsilastir(tekrar)
    fark = lambda i: f"{sayi(k[i][1])} − {sayi(k[i][0])} = {sayi(k[i][1] - k[i][0])}"
    s += ["── 5. Bir olay iki kez gelirse sonuç değişiyor mu? (S2: sensör başına anomali oranı, is/sorgular.py)",
          "  İki çalıştırma aynı ham satırlarda; yalnız tekrar ayıklama (dropDuplicates) değişir. Ayıklanmamış çalıştırmada",
          "  satırlara benzersiz kimlik eklenir, böylece dropDuplicates hiçbir satırı birebir aynı bulmaz.",
          f"  temiz satır: ayıklanmış {sayi(veri['temiz'])} · ayıklanmamış {sayi(tekrar['tekrarli_temiz'])} · "
          f"fark {sayi(tekrar['tekrarli_temiz'] - veri['temiz'])} (ham veride 6.003 tekrar; sensor_id'si olmayanlar"
          " iki çalıştırmada da karantinada)",
          f"  S2 ölçüm toplamı (ayıklanmamış − ayıklanmış): {fark('olcum')} · anomali toplamı: {fark('anomali')}",
          f"  sensör sayısı: {k['sensor'][0]} / {k['sensor'][1]} · ölçümü değişen sensör: {k['olcum_degisen']} · "
          f"anomali sayısı değişen: {k['anomali_degisen']}",
          "  Oran karşılaştırması S2 işlevinin anomali_yuzde sütunuyla yapılır; bu sütun 3 ondalığa yuvarlanmış yüzdedir:",
          f"    yuvarlanmış oranı değişen sensör: {k['oran_degisen']} · en büyük fark: {k['en_fark_sensor']} "
          f"%{ondalik(k['en_fark_degerler'][0], 3)} → %{ondalik(k['en_fark_degerler'][1], 3)} ({ondalik(k['en_fark'], 3)} puan)",
          f"    yuvarlamadan (anomali ÷ ölçüm): oranı değişen sensör {k['oran_degisen_tam']} · en büyük fark "
          f"{k['en_fark_tam_sensor']} {ondalik(k['en_fark_tam'], 4)} puan",
          f"  arızalı sensör listesi: {'aynı' if k['arizali'][0] == k['arizali'][1] else 'FARKLI'} "
          f"({len(k['arizali'][0])} / {len(k['arizali'][1])}: {', '.join(k['arizali'][0])})",
          f"  oranı en yüksek 10 sensörün sırası: {'aynı' if k['ilk10'][0] == k['ilk10'][1] else 'FARKLI'}",
          f"  ayıklanmış S2 ile A'nın analiz/sonuc/s2_sensor_anomali.csv (sensör, ölçüm, anomali): "
          f"{'aynı' if k['a_csv_ayni'] else 'FARKLI'}"]
    return "\n".join(s) + "\n"


def anahtar_csv_satirlari(veri, adaylar, tekrar):
    nokta = lambda x, b=2: f"{x:.{b}f}"
    satirlar = []
    for ad, _ in ADAYLAR:
        a = adaylar[ad]
        satirlar += [
            ("Z3", f"en büyük anahtarın payı · {ad}", nokta(a["pay"]), "%"),
            ("Z3", f"8 bölüm en dolu ÷ ortalama · Spark repartition · {ad}", nokta(a["spark"]["oran"]), "oran"),
            ("Z3", f"8 bölüm en dolu ÷ ortalama · Kafka crc32 hesap · {ad}", nokta(a["kafka"]["oran"]), "oran"),
            ("Z3", f"8 bölüm saatlik en dolu ÷ ortalama, ortanca · Spark repartition · {ad}",
             nokta(a["spark_saatlik"]["oran_ortanca"]), "oran"),
        ]
    k = tekrar_karsilastir(tekrar)
    satirlar += [
        ("Z3", "tekrar: ayıklanmamış − ayıklanmış temiz satır", str(tekrar["tekrarli_temiz"] - veri["temiz"]), "satır"),
        ("Z3", "tekrar: S2 anomali toplamı farkı (ayıklanmamış − ayıklanmış)", str(k["anomali"][1] - k["anomali"][0]), "olay"),
        ("Z3", "tekrar: S2 anomali oranı değişen sensör (3 ondalığa yuvarlanmış anomali_yuzde)",
         str(k["oran_degisen"]), "sensör"),
        ("Z3", "tekrar: S2 en büyük anomali oranı farkı (3 ondalığa yuvarlanmış anomali_yuzde)",
         nokta(abs(k["en_fark"]), 3), "yüzde puan"),
        ("Z3", "tekrar: S2 arızalı listesinde farklı sensör",
         str(len(set(k["arizali"][0]) ^ set(k["arizali"][1]))), "sensör"),
    ]
    return satirlar


# ── kafka ──────────────────────────────────────────────────────────────────
def kafka_olc(spark, konu, baslangic, bitis):
    bolum_sayisi = len(bitis)
    kayit = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", "kafka:29092")
             .option("assign", json.dumps({konu: sorted(int(b) for b in bitis)}))
             .option("startingOffsets", json.dumps({konu: baslangic}))
             .option("endingOffsets", json.dumps({konu: bitis}))
             .load()
             .select("partition", "key", F.col("key").cast("string").alias("anahtar_metni"))
             # Üretici anahtarı str(sensor_id) ile yazar: alan yoksa "" (boş anahtar), değeri null ise "None".
             .withColumn("bos_anahtar", F.col("key").isNull() | (F.length("key") == 0))
             .withColumn("none_anahtar", F.col("anahtar_metni") == "None")
             .withColumn("sensor_anahtari", F.col("anahtar_metni").rlike(r"^sensor-[0-9]+$"))
             .withColumn("tahmin", F.when(~F.col("bos_anahtar"), F.pmod(F.crc32("key"), F.lit(bolum_sayisi))))
             .cache())
    bolumler = {r["partition"]: r.asDict() for r in kayit.groupBy("partition").agg(
        F.count("*").alias("kayit"),
        F.sum(F.col("sensor_anahtari").cast("int")).alias("sensor_kayit"),
        F.countDistinct(F.when(F.col("sensor_anahtari"), F.col("key"))).alias("sensor"),
        F.sum(F.col("none_anahtar").cast("int")).alias("none"),
        F.sum(F.col("bos_anahtar").cast("int")).alias("bos")).collect()}
    dolu = kayit.filter(~F.col("bos_anahtar"))
    anahtarlar = (dolu.groupBy("anahtar_metni")
                  .agg(F.countDistinct("partition").alias("bolum"), F.first("partition").alias("p"),
                       F.first("tahmin").alias("t")))
    return {
        "bolum_sayisi": bolum_sayisi,
        "beklenen": sum(bitis[b] - baslangic[b] for b in bitis),
        "okunan": kayit.count(),
        "bolumler": bolumler,
        "anahtar_sayisi": anahtarlar.count(),
        "diger_anahtar": dolu.filter(~F.col("sensor_anahtari") & ~F.col("none_anahtar")).count(),
        "coklu_bolumlu_anahtar": anahtarlar.filter(F.col("bolum") > 1).count(),
        "eslesen_kayit": dolu.filter(F.col("tahmin") == F.col("partition")).count(),
        "eslesmeyen_kayit": dolu.filter(F.col("tahmin") != F.col("partition")).count(),
        "eslesmeyen_anahtar": anahtarlar.filter((F.col("bolum") > 1) | (F.col("p") != F.col("t"))).count(),
        "ornek": [(r["anahtar_metni"], r["p"]) for r in
                  anahtarlar.filter(F.col("anahtar_metni").isin("sensor-001", "sensor-002", "sensor-003", "None"))
                  .orderBy("anahtar_metni").collect()],
    }


def kafka_raporu(konu, baslangic, bitis, o, makine, olcum_ani):
    n = o["bolum_sayisi"]
    bos_bolum = {"kayit": 0, "sensor_kayit": 0, "sensor": 0, "none": 0, "bos": 0}
    bolumler = [o["bolumler"].get(b, bos_bolum) for b in range(n)]
    sayilar = [b["kayit"] for b in bolumler]
    ortalama = sum(sayilar) / n
    sensor_toplam = sum(b["sensor"] for b in bolumler)
    sensor_kayit_toplam = sum(b["sensor_kayit"] for b in bolumler)
    pay = lambda pay_, payda: "hesaplanamadı" if payda == 0 else "%" + ondalik(100 * pay_ / payda, 2)
    none_basligi = '"None" anahtarlı'
    none_eki = ' + "None"' if any(b["none"] for b in bolumler) else ''
    s = [f"Kafka konusunun bölüm dağılımı: {konu} ({n} bölüm, çoğaltma 1)",
         f"Ölçüm anı: {olcum_ani}", f"Makine: {makine}", "",
         "── Okunan aralık",
         "  ofset (başlangıç dahil, bitiş hariç): " + " · ".join(f"{b}:{baslangic[b]}-{bitis[b]}" for b in sorted(bitis)),
         f"  beklenen kayıt {sayi(o['beklenen'])} · okunan {sayi(o['okunan'])}", "",
         "── Bölüm başına kayıt (gerçek bölüm numarası)",
         f"  {'bölüm':>6}{'kayıt':>10}{'kayıt payı':>12}{'sensör':>8}{'sensör payı':>15}{'sensör kaydı payı':>19}"
         f"{none_basligi:>18}{'boş anahtarlı':>15}"]
    for i, b in enumerate(bolumler):
        s.append(f"  {i:>6}{sayi(b['kayit']):>10}{'%' + ondalik(100 * b['kayit'] / o['okunan'], 2):>12}{b['sensor']:>8}"
                 f"{pay(b['sensor'], sensor_toplam):>15}"
                 f"{pay(b['sensor_kayit'], sensor_kayit_toplam):>19}{sayi(b['none']):>18}{sayi(b['bos']):>15}")
    s += [f"  en dolu ÷ ortalama: {ondalik(max(sayilar) / ortalama, 2)} · en az ÷ ortalama: {ondalik(min(sayilar) / ortalama, 2)}",
          "  sensör payı = bölüme düşen sensör anahtarı ÷ bütün sensör anahtarları; sensör kaydı payı aynı oran kayıt üzerinden."
          + ("" if sensor_toplam else " Aralıkta sensör anahtarı yok: paylar hesaplanamadı."), "",
          "── Anahtar → bölüm (kaydın gerçek mesaj anahtarı)",
          f"  boş olmayan farklı anahtar: {o['anahtar_sayisi']} ({sensor_toplam} sensör"
          f"{none_eki}) · sensör ve \"None\" dışında anahtarlı kayıt: "
          f"{sayi(o['diger_anahtar'])}",
          *([f"  birden çok bölümde görünen anahtar: {o['coklu_bolumlu_anahtar']}"] if o["anahtar_sayisi"] else []),
          (f"  crc32(anahtar) % {n} (librdkafka consistent_random) ile gerçek bölüm: eşleşen kayıt {sayi(o['eslesen_kayit'])} · "
           f"eşleşmeyen kayıt {sayi(o['eslesmeyen_kayit'])} · eşleşmeyen anahtar {o['eslesmeyen_anahtar']}"
           if o["anahtar_sayisi"] else "  crc32 sınaması yapılamadı: aralıkta boş olmayan anahtar yok."),
          "  Üretici anahtarı str(sensor_id) ile yazar (araclar/uretici.py, akis): sensor_id değeri null olan kayıtta anahtar",
          "  \"None\" metnidir ve sabit bir bölüme gider; sensor_id alanı hiç olmayan kayıtta anahtar boştur ve librdkafka",
          "  onu rastgele bölüme yazar. Boş anahtarlı kayıtlar crc32 sınamasına girmez.",
          "  örnek: " + (" · ".join(f"{k} → {p}" for k, p in o["ornek"]) or "yok")]
    return "\n".join(s) + "\n"


def kafka_csv_satirlari(o):
    n = o["bolum_sayisi"]
    sayilar = [o["bolumler"].get(b, {"kayit": 0})["kayit"] for b in range(n)]
    satirlar = [("Z3", f"Kafka konusu ({n} bölüm) en dolu ÷ ortalama", f"{max(sayilar) / (sum(sayilar) / n):.2f}", "oran")]
    if o["anahtar_sayisi"]:                  # sınanacak anahtar yoksa "0 eşleşmeyen" anlamsızdır, yazılmaz
        satirlar += [
            ("Z3", "Kafka konusu: birden çok bölümde görünen anahtar", str(o["coklu_bolumlu_anahtar"]), "anahtar"),
            ("Z3", f"Kafka konusu: crc32(anahtar) % {n} ile eşleşmeyen kayıt", str(o["eslesmeyen_kayit"]), "kayıt"),
        ]
    return satirlar


# ── giriş ──────────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    alt = ap.add_subparsers(dest="komut", required=True)
    a1 = alt.add_parser("anahtar", help="aday anahtarların 8 bölüme dağılımı (toplu veri)")
    a1.add_argument("--beklenen-ham", type=int, default=3_000_000)
    a1.add_argument("--beklenen-temiz", type=int, default=2_992_770)
    a1.add_argument("--rapor", default="/kit/kanit/bolum-dengesi.txt")
    a2 = alt.add_parser("kafka", help="mevcut Kafka konusunun bölüm dağılımı")
    a2.add_argument("--konu", default="sensorler")
    a2.add_argument("--baslangic", required=True, help="bolum:ofset,… (dahil)")
    a2.add_argument("--bitis", required=True, help="bolum:ofset,… (hariç)")
    a2.add_argument("--rapor", default="/kit/kanit/kafka-bolum-dagilimi.txt")
    for p in (a1, a2):
        p.add_argument("--makine", required=True, help="bilgisayar, işlemci, RAM · Docker belleği ve CPU · Spark ayarı")
        p.add_argument("--csv", default="/kit/kanit/olcum/olcum-B.csv")
    a = ap.parse_args()

    olcum_ani = zaman_damgasi()
    if a.komut == "anahtar":
        spark = spark_oturumu("bolum-dengesi-anahtar")
        veri, adaylar, tekrar = anahtar_olc(spark, a.beklenen_ham, a.beklenen_temiz)
        spark.stop()
        metin = anahtar_raporu(veri, adaylar, tekrar, a.beklenen_ham, a.beklenen_temiz, a.makine, olcum_ani)
        if adaylar is None:
            print(metin)
            print(f"→ {a.rapor} ve {a.csv} değiştirilmedi", file=sys.stderr)
            sys.exit(2)
        notu = (f"{HAM} {veri['tarih_ilk']}…{veri['tarih_son']} · ham {veri['ham']} · temiz {veri['temiz']} satır · "
                f"8 bölüm · tarih = UTC günü")
        satirlar = anahtar_csv_satirlari(veri, adaylar, tekrar)
    else:
        baslangic, bitis = ofsetler(a.baslangic), ofsetler(a.bitis)
        spark = spark_oturumu("bolum-dengesi-kafka")
        o = kafka_olc(spark, a.konu, baslangic, bitis)
        spark.stop()
        if o["okunan"] == 0:
            print(f"Aralıkta kayıt yok (beklenen {o['beklenen']}): ölçüm yapılamadı.")
            print(f"→ {a.rapor} ve {a.csv} değiştirilmedi", file=sys.stderr)
            sys.exit(2)
        metin = kafka_raporu(a.konu, baslangic, bitis, o, a.makine, olcum_ani)
        notu = f"{a.konu} ofset " + " ".join(f"{b}:{baslangic[b]}-{bitis[b]}" for b in sorted(bitis))
        satirlar = kafka_csv_satirlari(o)

    print(metin)
    with open(a.rapor, "w", encoding="utf-8") as f:
        f.write(metin)
    eklenen, atlanan = csv_ekle(a.csv, satirlar, a.makine, olcum_ani[:10], notu)
    print(f"→ {a.rapor} · {a.csv}: {eklenen} satır eklendi, {atlanan} satır zaten vardı")


if __name__ == "__main__":
    main()
