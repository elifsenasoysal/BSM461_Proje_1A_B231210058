# -*- coding: utf-8 -*-
"""Watermark deneyi: aynı akış işi iki geç veri oranında çalıştırılır; watermark yüzünden sayıma
girmeyen olaylar ve Kafka'dan çıktıya geçen süre ölçülür.

Sabit ayarlar: watermark 28 dk · 1 dk sabit pencere · sensör başına sayım · tetikleme 10 s ·
çıktı modu update. Koşular arasında değişen tek ayar üreticinin geç veri oranıdır.

Bir koşu (her koşu yeni bir checkpoint ile başlar):
  1) Konunun bitiş ofsetleri alınır:
     docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler
  2) İş başlatılır; "HAZIR" satırı görünene kadar beklenir (sorgu Kafka'ya bağlandı, verilen ofsetten okuyor):
     docker compose exec spark spark-submit is/akis_watermark_deneyi.py kos --etiket gec-15 --gec-orani 0.15 \
         --baslangic 0:<ofset>,1:<ofset>,2:<ofset> --makine "<bilgisayar · Docker belleği ve CPU · Spark ayarı>"
  3) Üretici çalıştırılır (%30 koşusunda --gec-orani 0.3 eklenir):
     docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --hiz 50 --sure 600
  4) Üretici bitince ofsetler yeniden alınır ve koşunun son ofseti işe bildirilir:
     docker compose exec spark python3 is/akis_watermark_deneyi.py bildir --etiket gec-15 \
         --bitis 0:<ofset>,1:<ofset>,2:<ofset> --gonderilen <üreticinin toplamı>
  İş, her bölümde bu ofsete ulaşan batch tamamlanınca durur; ulaşamazsa zaman aşımıyla hata verir.
  Boş batch'ler durma koşulu değildir. Koşu sınırı ofsetlerle konduğu için konudaki eski kayıtlar
  ölçüme girmez.

Çıktı: koşu sonuçları /tmp/akis-watermark-deneyi/sonuclar.json dosyasında birikir. Spark'ın ilerleme
kayıtları (StreamingQueryProgress) her koşuda /tmp/akis-watermark-deneyi/ilerleme-<etiket>-<zaman>.json
dosyasına yazılır ve yolu koşu sonunda gösterilir. Rapor her koşudan sonra o ana kadarki bütün
koşulardan yeniden yazılır (kanit/akis-watermark-deneyi.txt); ölçüm satırları kanit/olcum/olcum-B.csv'ye
eklenir.

Checkpoint'e dayalı ölçümler (her kaydın okunduğu batch, atılan olaylar, ilk batch etkisi, Kafka
zamanından batch commit'ine geçen süre, koşu sonu zaman çizelgesi) deney yeniden çalıştırılmadan,
checkpoint ve Kafka kayıtları yerindeyken yeniden hesaplanabilir:
     docker compose exec spark spark-submit is/akis_watermark_deneyi.py yeniden-kur --etiket gec-15 gec-30
"""
import argparse, csv, datetime, json, os, statistics, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from akis_gecikme_olcumu import GEC_ESIK_MS, csv_ekle, ofsetler, ondalik  # noqa: E402

KONU = "sensorler"
WATERMARK_DK = 28
PENCERE_MS = 60_000
TETIKLEME_SN = 10
CIKTI_MODU = "update"
# Senaryo kartı (kanit/senaryo.txt): uyarı ≤ 600 s, kayıp ≤ %1
UYARI_HEDEFI_SN = 600
KAYIP_HEDEFI_YUZDE = 1.0
CALISMA_KOKU = "/tmp/akis-watermark-deneyi"
SONUCLAR = f"{CALISMA_KOKU}/sonuclar.json"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
GECIKME_ADI = "Kafka kayıt zaman damgasından (CreateTime) Spark batch commit'ine kadar gözlenen en büyük süre"


def bitis_dosyasi(etiket):
    return f"{CALISMA_KOKU}/bitis-{etiket}.json"


def iso_ms(metin):
    an = datetime.datetime.strptime(metin, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=datetime.timezone.utc)
    return int(an.timestamp() * 1000)


def saat(ms):
    if ms is None:
        return "yok"
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def kaynak_ofseti(ilerleme, alan):
    deger = ilerleme["sources"][0][alan]
    if isinstance(deger, str):
        deger = json.loads(deger)
    return {str(b): int(o) for b, o in (deger or {}).get(KONU, {}).items()}


def oturum(ad):
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName(ad)
             .config("spark.sql.session.timeZone", "UTC")
             # Varsayılan yalnız son 100 batch'in ilerleme kaydını tutar; sayaçlar bütün batch'lerden toplanır.
             .config("spark.sql.streaming.numRecentProgressUpdates", "100000")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def aralik_kayitlari(spark, F, baslangic, bitis):
    """Koşunun ofset aralığındaki Kafka kayıtları (başlangıç dahil, bitiş hariç)."""
    bolumler = sorted(int(b) for b in baslangic)
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:29092")
            .option("assign", json.dumps({KONU: bolumler}))
            .option("startingOffsets", json.dumps({KONU: baslangic}))
            .option("endingOffsets", json.dumps({KONU: bitis}))
            .load()
            .select("partition", "offset", F.col("value").cast("string").alias("govde"),
                    F.expr("unix_millis(timestamp)").alias("kafka_ms"))
            .withColumn("olay_ms", F.expr("unix_millis(to_timestamp(get_json_object(govde, '$.olay_zamani')))"))
            .withColumn("sensor_id", F.expr("get_json_object(govde, '$.sensor_id')"))
            .cache())


# ── Checkpoint'e dayalı ölçümler ──────────────────────────────────────────
def checkpoint_batchleri(checkpoint):
    """offsets/N: batch'in bitiş ofseti, batchTimestampMs, batchWatermarkMs; commits/N: dosyanın yazılma
    zamanı (batch'in çıktısı yazılıp commit edildiği an)."""
    batchler = []
    klasor = os.path.join(checkpoint, "offsets")
    for ad in sorted((x for x in os.listdir(klasor) if x.isdigit()), key=int):
        with open(os.path.join(klasor, ad), encoding="utf-8") as f:
            satirlar = f.read().splitlines()
        meta, kaynak = json.loads(satirlar[1]), json.loads(satirlar[2])
        commit = os.path.join(checkpoint, "commits", ad)
        batchler.append({"id": int(ad), "bitis": {str(b): int(o) for b, o in kaynak[KONU].items()},
                         "zaman_ms": meta["batchTimestampMs"], "watermark_ms": meta["batchWatermarkMs"],
                         "commit_ms": os.stat(commit).st_mtime_ns // 1_000_000 if os.path.exists(commit) else None})
    return batchler


def checkpoint_olcumleri(spark, F, kayitlar, checkpoint, baslangic, hedef, bildirim_yolu):
    batchler = checkpoint_batchleri(checkpoint)
    # Her batch, önceki batch'in bitiş ofsetinden kendi bitiş ofsetine kadar okur. Geç olaylar bir önceki
    # batch'in watermark'ıyla ayıklanır; bu yüzden her aralığa önceki batch'in watermark'ı da eklenir.
    araliklar, onceki, onceki_wm = [], dict(baslangic), 0
    for b in batchler:
        for p, son in b["bitis"].items():
            if son > onceki[p]:
                araliklar.append((b["id"], int(p), onceki[p], son, onceki_wm, b["watermark_ms"]))
        onceki, onceki_wm = b["bitis"], b["watermark_ms"]
    veri_idleri = sorted({a[0] for a in araliklar})
    son_veri = next(b for b in batchler if b["id"] == veri_idleri[-1])
    if son_veri["bitis"] != hedef:
        raise SystemExit(f"checkpoint'in son veri batch'i koşunun son ofsetinde bitmiyor: {son_veri['bitis']} ≠ {hedef}")

    ar = spark.createDataFrame(araliklar, "batch INT, p INT, bas LONG, bit LONG, ayiklama_wm LONG, kendi_wm LONG")
    j = (kayitlar.join(ar, (F.col("partition") == F.col("p")) & (F.col("offset") >= F.col("bas"))
                       & (F.col("offset") < F.col("bit")))
         .withColumn("pencere_sonu", (F.floor(F.col("olay_ms") / PENCERE_MS) + 1) * PENCERE_MS)
         .cache())

    # Atılan olay: penceresinin sonu, okunduğu batch'teki ayıklama watermark'ını geçmemiş olan.
    gruplar = (j.filter(F.col("pencere_sonu") <= F.col("ayiklama_wm"))
               .groupBy("batch", "pencere_sonu", "sensor_id")
               .agg(F.count("*").alias("n"), F.first("ayiklama_wm").alias("wm"),
                    F.sort_array(F.collect_list(F.struct("partition", "offset", "olay_ms", "kafka_ms"))).alias("k"))
               .collect())
    coklu = [{"batch": g["batch"], "pencere_ms": g["pencere_sonu"] - PENCERE_MS, "sensor_id": g["sensor_id"],
              "ayiklama_wm_ms": g["wm"],
              "kayitlar": [{"bolum": r["partition"], "ofset": r["offset"], "olay_ms": r["olay_ms"],
                            "kafka_ms": r["kafka_ms"]} for r in g["k"]]}
             for g in sorted(gruplar, key=lambda g: (g["batch"], g["pencere_sonu"], g["sensor_id"])) if g["n"] > 1]

    # İlk batch etkisi: ayıklama watermark'ı 0 olan veri batch'lerinde hiçbir olay atılmaz. Tahmin: batch'in
    # kendi watermark'ı (o da 0 ise batch'teki en büyük olay_zamani − W) geçerli olsaydı atılacak olanlar.
    muaf = j.filter(F.col("ayiklama_wm") == 0)
    muaf = (muaf.join(muaf.groupBy("batch").agg(F.max("olay_ms").alias("en_buyuk")), "batch")
            .withColumn("esik", F.when(F.col("kendi_wm") > 0, F.col("kendi_wm"))
                        .otherwise(F.col("en_buyuk") - WATERMARK_DK * 60_000)))
    muaf_satir = sorted(muaf.groupBy("batch").agg(F.count("*").alias("kayit"),
                                                  F.sum((F.col("pencere_sonu") <= F.col("esik")).cast("int")).alias("muaf"))
                        .collect(), key=lambda r: r["batch"])

    # Kafka'dan batch commit'ine geçen süre: bir batch'teki en eski kaydın Kafka zaman damgasından (CreateTime,
    # üreticinin yazdığı) o batch'in commits/N dosyasının yazılmasına kadar. Batch başına en büyük süredir.
    commit = {b["id"]: b["commit_ms"] for b in batchler}
    sureler = sorted(((commit[r["batch"]] - r["k"]) / 1000, r["batch"], r["k"], commit[r["batch"]])
                     for r in j.groupBy("batch").agg(F.min("kafka_ms").alias("k")).collect()
                     if commit.get(r["batch"]) is not None)
    en = sureler[-1]

    return {
        "checkpoint_batch_sayisi": len(batchler), "veri_batch_sayisi": len(veri_idleri), "yerlesen_kayit": j.count(),
        "atilan_yeniden": {"ham": sum(g["n"] for g in gruplar), "grup": len(gruplar), "coklu_gruplar": coklu},
        "ilk_batchler": [{"id": r["batch"], "kayit": r["kayit"], "muaf_tahmin": r["muaf"]} for r in muaf_satir],
        "gecikme_kafka_commit_sn": {"medyan": statistics.median(s[0] for s in sureler), "en_buyuk": en[0],
                                    "batch": en[1], "kafka_ms": en[2], "commit_ms": en[3]},
        "zaman_cizelgesi": {
            "son_kafka_ms": j.agg(F.max("kafka_ms")).first()[0],
            "son_veri_batch": {k: son_veri[k] for k in ("id", "zaman_ms", "watermark_ms", "commit_ms")},
            "sonraki_batchler": [{k: b[k] for k in ("id", "zaman_ms", "watermark_ms", "commit_ms")}
                                 for b in batchler if b["id"] > son_veri["id"]],
            "bildirim_ms": os.stat(bildirim_yolu).st_mtime_ns // 1_000_000 if os.path.exists(bildirim_yolu) else None},
    }


# ── bildir: koşunun son ofsetini çalışan işe iletir ─────────────────────────
def bildir(a):
    os.makedirs(CALISMA_KOKU, exist_ok=True)
    yol = bitis_dosyasi(a.etiket)
    with open(yol + ".yaziliyor", "w", encoding="utf-8") as f:
        json.dump({"bitis": ofsetler(a.bitis), "gonderilen": a.gonderilen}, f)
    os.replace(yol + ".yaziliyor", yol)          # iş dosyayı yarım yazılmış hâlde okumasın
    print(f"bitiş bildirildi: {yol}")


# ── kos: bir koşu ──────────────────────────────────────────────────────────
def kos(a):
    from pyspark.sql import functions as F

    baslangic = ofsetler(a.baslangic)
    os.makedirs(CALISMA_KOKU, exist_ok=True)
    isaret = bitis_dosyasi(a.etiket)
    if os.path.exists(isaret):
        os.remove(isaret)                        # önceki koşudan kalan bildirim bu koşuyu durdurmasın
    damga = f"{datetime.datetime.now(datetime.timezone.utc):%Y%m%dT%H%M%SZ}"
    checkpoint = f"{CALISMA_KOKU}/checkpoint-{a.etiket}-{damga}"
    ilerleme_yolu = f"{CALISMA_KOKU}/ilerleme-{a.etiket}-{damga}.json"
    if os.path.exists(checkpoint):
        raise SystemExit(f"checkpoint zaten var: {checkpoint}")

    spark = oturum(f"akis-watermark-deneyi-{a.etiket}")
    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("assign", json.dumps({KONU: sorted(int(b) for b in baslangic)}))
           .option("startingOffsets", json.dumps({KONU: baslangic}))
           .load())
    olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    sayim = (olaylar.withWatermark("olay_zamani", f"{WATERMARK_DK} minutes")
             .groupBy(F.window("olay_zamani", "1 minute"), F.col("sensor_id"))
             .agg(F.count("*").alias("olay_sayisi"))
             .select(F.expr("unix_millis(window.start)").alias("pencere_ms"), "sensor_id", "olay_sayisi"))

    son_sayim = {}

    def topla(df, batch_id):
        # update modunda bir batch yalnız o batch'te değişen (pencere, sensör) satırlarını verir ve değer
        # o çiftin o ana kadarki toplam sayımıdır. Bu yüzden her çiftin son değeri saklanır.
        for r in df.collect():
            son_sayim[(r["pencere_ms"], r["sensor_id"])] = r["olay_sayisi"]

    q = (sayim.writeStream.outputMode(CIKTI_MODU).foreachBatch(topla)
         .option("checkpointLocation", checkpoint)
         .trigger(processingTime=f"{TETIKLEME_SN} seconds").start())

    try:
        # İlk ilerleme kaydı, sorgunun Kafka'dan bitiş ofsetini alıp ilk tetiklemeyi bitirdiğini gösterir.
        while q.lastProgress is None:
            if not q.isActive:
                raise SystemExit(f"sorgu başlamadan durdu: {q.exception()}")
            time.sleep(1)
        print(f"HAZIR · etiket {a.etiket} · başlangıç {baslangic} · Kafka'dan alınan son ofset "
              f"{kaynak_ofseti(q.lastProgress, 'latestOffset')} · checkpoint {checkpoint}", flush=True)

        sinir = time.time() + a.zaman_asimi
        hedef, gonderilen = None, None
        while True:
            if not q.isActive:
                raise SystemExit(f"sorgu beklenmedik biçimde durdu: {q.exception()}")
            if hedef is None and os.path.exists(isaret):
                with open(isaret, encoding="utf-8") as f:
                    bildirim = json.load(f)
                hedef = {str(b): int(o) for b, o in bildirim["bitis"].items()}
                gonderilen = bildirim.get("gonderilen")
                if set(hedef) != set(baslangic):
                    raise SystemExit("bildirilen bitiş ile başlangıç aynı bölümleri içermiyor")
                print(f"bitiş ofseti alındı: {hedef}", flush=True)
            if hedef is not None:
                veri_batchleri = [p for p in q.recentProgress if p["numInputRows"] > 0]
                ulasilan = kaynak_ofseti(veri_batchleri[-1], "endOffset") if veri_batchleri else {}
                if all(ulasilan.get(b, -1) >= hedef[b] for b in hedef):
                    break
            if time.time() > sinir:
                raise SystemExit(f"zaman aşımı: {a.zaman_asimi} s içinde koşunun son ofsetine ulaşılamadı")
            time.sleep(2)
    finally:
        # Koşu başarısız olsa da ilerleme kayıtları saklanır.
        q.stop()
        ilerleme = q.recentProgress
        with open(ilerleme_yolu, "w", encoding="utf-8") as f:
            json.dump(ilerleme, f, ensure_ascii=False, indent=1)
        print(f"Spark ilerleme kayıtları ({len(ilerleme)} kayıt): {ilerleme_yolu}", flush=True)
    print(f"son ofsete ulaşıldı: {ulasilan}", flush=True)
    if ulasilan != hedef:
        raise SystemExit(f"koşu aralığı dışında kayıt okundu: ulaşılan {ulasilan}, beklenen {hedef}")

    girdi = sum(p["numInputRows"] for p in ilerleme)
    spark_atilan = sum(s.get("numRowsDroppedByWatermark", 0) for p in ilerleme for s in p.get("stateOperators", []))
    son_watermark = max(iso_ms(p["eventTime"]["watermark"]) for p in ilerleme if "watermark" in p.get("eventTime", {}))

    kayitlar = aralik_kayitlari(spark, F, baslangic, hedef)
    kafka_kayit = kayitlar.count()
    tekrar = kafka_kayit - kayitlar.select("govde").distinct().count()
    gec_kayit = kayitlar.filter(F.col("kafka_ms") - F.col("olay_ms") > GEC_ESIK_MS).count()
    olcumler = checkpoint_olcumleri(spark, F, kayitlar, checkpoint, baslangic, hedef, isaret)
    spark.stop()

    cikti = sum(son_sayim.values())
    acik = {k: v for k, v in son_sayim.items() if k[0] + PENCERE_MS > son_watermark}
    sonuc = {
        "etiket": a.etiket, "gec_orani": a.gec_orani, "makine": a.makine,
        "baslangic": baslangic, "bitis": hedef, "checkpoint": checkpoint, "ilerleme_kaydi": ilerleme_yolu,
        "kafka_kayit": kafka_kayit, "spark_girdi": girdi, "gonderilen": gonderilen, "tekrar": tekrar,
        "olculen_gec_yuzde": 100 * gec_kayit / kafka_kayit if kafka_kayit else None,
        "cikti": cikti, "kayip": girdi - cikti, "spark_atilan": spark_atilan,
        "pencere_sensor": len(son_sayim), "acik_pencere_sensor": len(acik), "acik_olay": sum(acik.values()),
        "son_watermark_ms": son_watermark, "batch_sayisi": len(ilerleme),
        "tarih": datetime.date.today().isoformat(),
        **olcumler,
    }
    sonuclari_kaydet([sonuc])
    raporu_yaz(a.rapor)
    eklenen, atlanan = csv_yaz(a.csv, sonuc)
    print(f"✓ rapor {a.rapor} · {a.csv}: {eklenen} ölçüm eklendi, {atlanan} ölçüm zaten vardı")


# ── yeniden-kur: checkpoint'e dayalı ölçümleri deney çalıştırmadan yeniden hesaplar ─────────
def yeniden_kur(a):
    from pyspark.sql import functions as F

    tum = sonuclari_oku()
    eksik = [e for e in a.etiket if e not in tum]
    if eksik:
        raise SystemExit(f"sonuclar.json içinde yok: {eksik}")
    spark = oturum("akis-watermark-deneyi-yeniden-kur")
    guncel = []
    for e in a.etiket:
        k = tum[e]
        kayitlar = aralik_kayitlari(spark, F, k["baslangic"], k["bitis"])
        olcumler = checkpoint_olcumleri(spark, F, kayitlar, k["checkpoint"], k["baslangic"], k["bitis"],
                                        bitis_dosyasi(e))
        kayitlar.unpersist()
        # Yerine konan eski alanlar: ilerleme kayıtlarından hesaplanan ilk batch tahmini ve gecikme üst sınırı.
        for eski in ("ilk_batch", "gecikme_sinir_sn"):
            k.pop(eski, None)
        k.update(olcumler)
        k["yeniden_kurulum"] = f"{datetime.datetime.now(datetime.timezone.utc):%Y-%m-%d %H:%M} UTC"
        guncel.append(k)
        print(f"{e}: atılan ham {olcumler['atilan_yeniden']['ham']} (kayıp {k['kayip']}) · grup "
              f"{olcumler['atilan_yeniden']['grup']} (Spark sayacı {k['spark_atilan']}) · en büyük süre "
              f"{olcumler['gecikme_kafka_commit_sn']['en_buyuk']:.1f} s", flush=True)
    spark.stop()
    sonuclari_kaydet(guncel)
    raporu_yaz(a.rapor)
    for k in guncel:
        eklenen, atlanan = csv_yaz(a.csv, k)
        print(f"✓ {k['etiket']} · {a.csv}: {eklenen} ölçüm eklendi, {atlanan} ölçüm zaten vardı")
    print(f"✓ rapor {a.rapor}")


# ── Sonuçlar, rapor ve ölçüm satırları ────────────────────────────────────
def sonuclari_oku():
    if not os.path.exists(SONUCLAR):
        return {}
    with open(SONUCLAR, encoding="utf-8") as f:
        return json.load(f)


def sonuclari_kaydet(sonuclar):
    tum = sonuclari_oku()
    for s in sonuclar:
        tum[s["etiket"]] = s
    with open(SONUCLAR + ".yaziliyor", "w", encoding="utf-8") as f:
        json.dump(tum, f, ensure_ascii=False, indent=1)
    os.replace(SONUCLAR + ".yaziliyor", SONUCLAR)


def raporu_yaz(yol):
    rapor = rapor_metni(sonuclari_oku())
    with open(yol, "w", encoding="utf-8") as f:
        f.write(rapor)
    print("\n" + rapor)


def yuzde(pay, payda):
    return None if not payda else 100 * pay / payda


def yuzde_metni(deger):
    return "hesaplanamadı" if deger is None else f"%{ondalik(deger, 2)}"


def oran_etiketi(s):
    return f"%{ondalik(100 * s['gec_orani'], 0)} geç"


def muaf_toplami(k):
    return sum(b["muaf_tahmin"] for b in k["ilk_batchler"])


def rapor_metni(tum):
    kosular = sorted(tum.values(), key=lambda s: s["gec_orani"])
    sutun = 26

    def satir(ad, degerler):
        return f"  {ad:<46}" + "".join(f"{d:>{sutun}}" for d in degerler)

    def esit(a, b):
        return f"{a} {'✓' if a == b else '✗'}"

    s = [f"Watermark deneyi · konu {KONU} · watermark {WATERMARK_DK} dk · 1 dk sabit pencere · sensör başına sayım · "
         f"tetikleme {TETIKLEME_SN} s",
         "Koşular arasında değişen tek ayar üreticinin geç veri oranıdır; hız, süre ve iş ayarları aynıdır.",
         "Makine: " + " | ".join(sorted({k["makine"] for k in kosular})),
         "Bütün saatler UTC'dir.", "",
         "── Çıktı modu ve toplam",
         f"  Çıktı modu {CIKTI_MODU}: her batch yalnız o batch'te değişen (pencere, sensör) satırlarını, o çiftin o ana",
         "  kadarki toplam sayımıyla yazar. Çıktıda sayılan olay = her (pencere, sensör) çiftinin SON sayımlarının toplamı.",
         "  Koşu sonunda watermark'ı geçmemiş (henüz kapanmamış) pencereler de bu toplamdadır; içlerindeki olaylar",
         "  sayılmıştır, kayıp değildir. Sayıma girmeyen olay = Spark'ın okuduğu kayıt − çıktıda sayılan olay.",
         "  Spark'ın numRowsDroppedByWatermark sayacı ayrı gösterilir: batch içindeki kısmi toplamadan sonraki satırları",
         "  sayar (aynı batch, pencere ve sensördeki geç olaylar tek satır olur), bu yüzden ham olay sayısından küçük",
         "  olabilir (aşağıda \"Atılan olaylar\").",
         "  Koşu, iş her Kafka bölümünde koşunun son ofsetine ulaşan batch'i tamamlayınca durdurulmuştur.", "",
         "── Koşuların ofset aralıkları (bölüm: başlangıç → bitiş, bitiş hariç)"]
    for k in kosular:
        s.append(f"  {oran_etiketi(k)}: " + " · ".join(f"{b}: {k['baslangic'][b]} → {k['bitis'][b]}"
                                                     for b in sorted(k["bitis"], key=int)))
    s += ["", "── Koşular", satir("", [oran_etiketi(k) for k in kosular])]
    s.append(satir("Kafka giriş kaydı (ofset aralığı)", [k["kafka_kayit"] for k in kosular]))
    s.append(satir("Spark'ın okuduğu kayıt (numInputRows)", [k["spark_girdi"] for k in kosular]))
    s.append(satir("üreticinin bildirdiği gönderilen", [k["gonderilen"] if k["gonderilen"] is not None else "verilmedi"
                                                        for k in kosular]))
    s.append(satir("tekrar kaydı (aynı gövde, doğrudan sayım)", [k["tekrar"] for k in kosular]))
    s.append(satir("gönderilen + tekrar = Kafka giriş kaydı?",
                   ["gönderilen yok" if k["gonderilen"] is None else esit(k["gonderilen"] + k["tekrar"], k["kafka_kayit"])
                    for k in kosular]))
    s.append(satir("ölçülen geç oranı (Kafka zamanı − olay > 1 s)", [yuzde_metni(k["olculen_gec_yuzde"]) for k in kosular]))
    s.append(satir("çıktıda sayılan olay (Σ son sayım)", [k["cikti"] for k in kosular]))
    s.append(satir("  bunun açık pencerelerdeki kısmı", [f"{k['acik_olay']} ({k['acik_pencere_sensor']} çift)" for k in kosular]))
    s.append(satir("sayıma girmeyen olay (okunan − çıktı)", [k["kayip"] for k in kosular]))
    s.append(satir("  Kafka giriş kaydına oranı", [yuzde_metni(yuzde(k["kayip"], k["kafka_kayit"])) for k in kosular]))
    s.append(satir("Spark numRowsDroppedByWatermark", [k["spark_atilan"] for k in kosular]))
    s.append(satir("yeniden kurulan atılan olay = sayıma girmeyen?",
                   [esit(k["atilan_yeniden"]["ham"], k["kayip"]) for k in kosular]))
    s.append(satir("  (batch, pencere, sensör) grubu = Spark sayacı?",
                   [esit(k["atilan_yeniden"]["grup"], k["spark_atilan"]) for k in kosular]))
    s.append(satir("Spark ilerleme kaydı (tetikleme)", [k["batch_sayisi"] for k in kosular]))
    s.append(satir("checkpoint batch'i / veri içeren", [f"{k['checkpoint_batch_sayisi']} / {k['veri_batch_sayisi']}"
                                                       for k in kosular]))
    s.append(satir("ayıklama watermark'ı 0 olan veri batch'leri",
                   [", ".join(f"#{b['id']}" for b in k["ilk_batchler"]) + f": {sum(b['kayit'] for b in k['ilk_batchler'])} kayıt"
                    for k in kosular]))
    s.append(satir("  atılmayıp sayılan geç olay (tahmin)", [muaf_toplami(k) for k in kosular]))
    s.append(satir("Kafka zamanı → batch commit: medyan", [f"{ondalik(k['gecikme_kafka_commit_sn']['medyan'], 1)} s"
                                                          for k in kosular]))
    s.append(satir("Kafka zamanı → batch commit: en büyük", [f"{ondalik(k['gecikme_kafka_commit_sn']['en_buyuk'], 1)} s"
                                                            for k in kosular]))
    s += ["  Tetikleme sayısı, üretici bittikten sonra koşunun son ofseti bildirilene kadar geçen beklemeye göre değişir;",
          "  veri gelmeyen ve watermark'ı değiştirmeyen tetiklemeler checkpoint'e batch yazmaz.", "",
          "── Spark ilerleme kayıtları"]
    for k in kosular:
        if k.get("ilerleme_kaydi"):
            s.append(f"  {oran_etiketi(k)}: {k['ilerleme_kaydi']}")
    saklanmayan = [oran_etiketi(k) for k in kosular if not k.get("ilerleme_kaydi")]
    if saklanmayan:
        s += [f"  {', '.join(saklanmayan)}: SAKLANMADI. Bu koşular, ilerleme kayıtlarının dosyaya yazılması eklenmeden",
              "    önce yapıldı; Spark olay günlüğü kapalıydı ve kayıtlar yalnız bellekte tutuldu. numInputRows,",
              "    numRowsDroppedByWatermark, tetikleme sayısı ve son watermark koşu sırasında bu kayıtlardan toplanıp",
              "    sonuclar.json'a yazılmış değerlerdir."]
    yeniden = [k for k in kosular if k.get("yeniden_kurulum")]
    if yeniden:
        s += ["  Checkpoint'e dayalı satırlar (batch yerleşimi, atılan olaylar, ilk batch etkisi, Kafka zamanı → batch",
              "  commit, zaman çizelgesi) şu koşularda koşudan sonra checkpoint ve Kafka kayıtlarından yeniden kuruldu:",
              "    " + ", ".join(f"{oran_etiketi(k)} ({k['yeniden_kurulum']})" for k in yeniden) + "."]
    s += ["",
          "── Atılan olaylar: ham sayım ve Spark sayacı",
          "  Yeniden kurulum: her Kafka kaydı, checkpoint offsets/N dosyalarındaki batch bitiş ofsetlerine göre okunduğu",
          "  batch'e yerleştirildi. Penceresinin sonu, bir önceki batch'in watermark'ını (offsets/N−1 batchWatermarkMs)",
          "  geçmemiş olaylar atılmış sayıldı. Bu kural tablodaki iki eşitliği de verir. Ham sayım ile Spark sayacı",
          "  arasındaki fark, aynı batch'te aynı (pencere, sensör) grubuna düşen atılmış olaylardan gelir:"]
    for k in kosular:
        fark = k["atilan_yeniden"]["ham"] - k["atilan_yeniden"]["grup"]
        s.append(f"  {oran_etiketi(k)}: {k['atilan_yeniden']['ham']} − {k['atilan_yeniden']['grup']} = {fark}"
                 + ("" if k["atilan_yeniden"]["coklu_gruplar"] else " (birden çok olay içeren grup yok)"))
        for g in k["atilan_yeniden"]["coklu_gruplar"]:
            s.append(f"    batch {g['batch']} · {g['sensor_id']} · pencere [{saat(g['pencere_ms'])[:5]}, "
                     f"{saat(g['pencere_ms'] + PENCERE_MS)[:5]}) · önceki batch'in watermark'ı {saat(g['ayiklama_wm_ms'])}"
                     f" · {len(g['kayitlar'])} olay:")
            for r in g["kayitlar"]:
                s.append(f"      bölüm {r['bolum']} ofset {r['ofset']} · olay_zamani {saat(r['olay_ms'])} · "
                         f"Kafka zamanı {saat(r['kafka_ms'])}")
    s += ["",
          "── Tekrarlar hangi toplamda?",
          "  Kafka giriş kaydı ve Spark'ın okuduğu kayıt tekrarları içerir; üreticinin bildirdiği gönderilen sayısı içermez",
          "  (gönderilen + tekrar = Kafka giriş kaydı). İş tekrar ayıklamadığı için çıktıda sayılan olay, zamanında gelen",
          "  tekrarları içerir; sayıma girmeyen olaylar arasında geç gelen tekrarlar da olabilir. Kayıp yüzdesinin paydası",
          "  Kafka giriş kaydıdır.", "",
          "── İlk batch etkisi",
          "  Spark watermark'ı bir batch bittikten sonra, o ana kadar görülen en büyük olay_zamani − W olarak günceller ve",
          "  geç olayları bir önceki batch'in watermark'ıyla ayıklar. İlk veri batch'i ile ondan sonraki batch bu yüzden",
          "  ayıklama watermark'ı 0 iken çalışır; bu batch'lerdeki geç olayların hiçbiri atılmaz. Tahmin: batch'in kendi",
          "  watermark'ı (o da 0 ise batch'teki en büyük olay_zamani − W) geçerli olsaydı atılacak olay sayısı."]
    for k in kosular:
        s.append(f"  {oran_etiketi(k)}: " + " · ".join(f"batch {b['id']}: {b['kayit']} kayıt, {b['muaf_tahmin']} olay"
                                                     for b in k["ilk_batchler"])
                 + f" → toplam {muaf_toplami(k)} (yaklaşık ilk {len(k['ilk_batchler']) * TETIKLEME_SN} s'lik veri)")
    s += ["", "── Koşu sonu zaman çizelgesi"]
    for k in kosular:
        z = k["zaman_cizelgesi"]
        sv = z["son_veri_batch"]
        s += [f"  {oran_etiketi(k)}:",
              f"    aralıktaki son Kafka kaydı (CreateTime): {saat(z['son_kafka_ms'])}",
              f"    son veri batch'i #{sv['id']}: tetikleme {saat(sv['zaman_ms'])} · commit {saat(sv['commit_ms'])} · "
              f"watermark {saat(sv['watermark_ms'])}"]
        onceki_wm, ilerleme = sv["watermark_ms"], 0
        for b in z["sonraki_batchler"]:
            s.append(f"    batch #{b['id']}: tetikleme {saat(b['zaman_ms'])} · veri yok · watermark {saat(onceki_wm)} → "
                     f"{saat(b['watermark_ms'])}")
            ilerleme += b["watermark_ms"] > onceki_wm
            onceki_wm = b["watermark_ms"]
        if z["sonraki_batchler"]:
            s += [f"    Son veri batch'inden sonra watermark, veri içermeyen batch'lerde {ilerleme} kez ilerledi (son veri",
                  "    batch'inde görülen olayların yansıması); sonra checkpoint'e batch yazılmadı."]
        else:
            s.append("    Son veri batch'inden sonra checkpoint'e batch yazılmadı.")
        s += [f"    koşu sonu ofsetinin işe bildirimi: {saat(z['bildirim_ms'])} (ofsetler bildirimden önce alındı)",
              "    Bildirilen ofset son veri batch'inin bitiş ofsetine eşittir: son veri batch'inin tetiklemesinden",
              "    koşu sonu ofsetinin alındığı ana kadar konuya kayıt yazılmamıştır."]
    s.append("")
    s.append(f"── Sonuç 1: kayıp (kart: kayıp ≤ %{ondalik(KAYIP_HEDEFI_YUZDE, 0)})")
    for k in kosular:
        y = yuzde(k["kayip"], k["kafka_kayit"])
        durum = "kart sınırı içinde" if y is not None and y <= KAYIP_HEDEFI_YUZDE else "kart sınırı AŞILDI"
        s.append(f"  {oran_etiketi(k)}: ölçülen sayıma girmeyen {k['kayip']} / {k['kafka_kayit']} kayıt = {yuzde_metni(y)}"
                 f" → {durum}")
        duyarlilik = k["kayip"] + muaf_toplami(k)
        s.append(f"    duyarlılık hesabı: ilk batch'lerde atılabileceği tahmin edilen {muaf_toplami(k)} olay da eklenirse "
                 f"{duyarlilik} = {yuzde_metni(yuzde(duyarlilik, k['kafka_kayit']))}")
    if len(kosular) >= 2 and kosular[0]["kayip"] and kosular[0]["kafka_kayit"] and kosular[-1]["kafka_kayit"]:
        kat = yuzde(kosular[-1]["kayip"], kosular[-1]["kafka_kayit"]) / yuzde(kosular[0]["kayip"], kosular[0]["kafka_kayit"])
        s.append(f"  Geç veri oranı {oran_etiketi(kosular[0])} → {oran_etiketi(kosular[-1])} olunca ölçülen kayıp oranı "
                 f"{ondalik(kat, 2)} katına çıktı (aynı W = {WATERMARK_DK} dk).")
    append_sn = PENCERE_MS / 1000 + WATERMARK_DK * 60
    s += ["", f"── Sonuç 2: uyarı gecikmesi (kart: uyarı ≤ {UYARI_HEDEFI_SN} s)",
          f"  Ölçülen: {GECIKME_ADI}:"]
    for k in kosular:
        g = k["gecikme_kafka_commit_sn"]
        s += [f"    {oran_etiketi(k)}: {ondalik(g['en_buyuk'], 1)} s · batch başına medyan {ondalik(g['medyan'], 1)} s",
              f"      batch {g['batch']}: en eski Kafka kaydı {saat(g['kafka_ms'])} → commits/{g['batch']} yazılma "
              f"{saat(g['commit_ms'])}"]
    s += ["  Kafka zamanı, konunun CreateTime damgasıdır (üretici kaydı gönderirken yazar). Batch commit anı checkpoint",
          "  commits/N dosyasının yazılma zamanıdır; süre, batch'teki en eski kaydın Kafka zamanından ölçülür. Üretici ve",
          "  Spark aynı Docker sanal makinesinde, aynı saatle çalışır."]
    if yeniden:
        s += ["  " + ", ".join(oran_etiketi(k) for k in yeniden) + ": bu değer koşudan sonra checkpoint ve Kafka kayıtlarından",
              "  yeniden kuruldu; commits/N dosyalarının özgün yazılma zamanları kullanıldı."]
    s += ["  Uyarının üretildiği ya da teslim edildiği an ölçülmedi (bu deneyde uyarı üreten bir çıkış yoktur). Ölçülen",
          "  süre uyarı yolunun yalnız Spark'ta sayımın güncellendiği adıma kadarki kısmıdır; bu yüzden 600 s uyarı",
          "  hedefinin sağlandığı bu deneyden kesin olarak söylenemez.",
          "  update modunun bedeli: bir pencerenin sayımı geç olaylar geldikçe yeniden yazılır; çıktıyı okuyan taraf aynı",
          "  (pencere, sensör) anahtarını güncelleyebilmelidir.",
          f"  append modunda (hesap, ölçülmedi): pencere ancak sonu watermark'ı geçince, yani pencere sonu + {WATERMARK_DK} dk "
          "sonra", f"  yazılır; pencerenin başındaki olay için yalnız bu bekleme ~{ondalik(append_sn, 0)} s'dir ve "
          f"{UYARI_HEDEFI_SN} s hedefini aşar.",
          "  Geç gelen olayda olayın gerçekleştiği andan ölçülen gecikme, olayın Kafka'ya geç ulaşma süresini de içerir",
          "  (geç olaylarda p50 ~15 dk, kanit/akis-gecikme-dagilimi.txt); bu kısım akış işinin denetiminde değildir."]
    return "\n".join(s) + "\n"


def olcum_satirlari(k):
    oran = oran_etiketi(k)
    satirlar = [
        ("Z8", f"watermark deneyi {oran}: Kafka giriş kaydı", str(k["kafka_kayit"]), "kayıt"),
        ("Z8", f"watermark deneyi {oran}: çıktıda sayılan olay", str(k["cikti"]), "olay"),
        ("Z8", f"watermark deneyi {oran}: sayıma girmeyen olay", str(k["kayip"]), "olay"),
        ("Z8", f"watermark deneyi {oran}: sayıma girmeyen olay oranı", f"{yuzde(k['kayip'], k['kafka_kayit']):.2f}", "%"),
        ("Z8", f"watermark deneyi {oran}: Spark numRowsDroppedByWatermark", str(k["spark_atilan"]), "satır"),
        ("Z8", f"watermark deneyi {oran}: tekrar kaydı", str(k["tekrar"]), "kayıt"),
    ]
    if k["gonderilen"] is not None:
        satirlar.insert(1, ("Z8", f"watermark deneyi {oran}: üreticinin gönderilen sayısı", str(k["gonderilen"]), "olay"))
    return satirlar


def csv_yaz(yol, k):
    aralik = " ".join(f"{b}:{k['baslangic'][b]}-{k['bitis'][b]}" for b in sorted(k["bitis"], key=int))
    notu = (f"{KONU} ofset {aralik} · W={WATERMARK_DK} dk, pencere 1 dk, tetikleme {TETIKLEME_SN} s, "
            f"{CIKTI_MODU} modu")
    eklenen, atlanan = csv_ekle(yol, olcum_satirlari(k), k["makine"], k["tarih"], notu)
    gecikme = ("Z8", f"watermark deneyi {oran_etiketi(k)}: {GECIKME_ADI}",
               f"{k['gecikme_kafka_commit_sn']['en_buyuk']:.1f}", "s")
    ortak_not = notu + " · checkpoint commits/N yazılma zamanı − batch'teki en eski CreateTime"
    # kos ile yeniden-kur aynı ölçümü yalnız not ekinde ayrışan iki notla yazar. Aynı konu, ofset aralığı ve
    # ölçüm için satır zaten varsa (hangi yoldan yazılmış olursa olsun) ikincisi eklenmez.
    if gecikme_satiri_var(yol, gecikme[0], gecikme[1], ortak_not):
        return eklenen, atlanan + 1
    gecikme_notu = ortak_not + (" · koşudan sonra checkpoint ve Kafka kayıtlarından yeniden kuruldu"
                                if k.get("yeniden_kurulum") else "")
    e, a = csv_ekle(yol, [gecikme], k["makine"], k["tarih"], gecikme_notu)
    return eklenen + e, atlanan + a


def gecikme_satiri_var(yol, bilesen, ne, ortak_not):
    if not os.path.exists(yol) or os.path.getsize(yol) == 0:
        return False
    with open(yol, newline="", encoding="utf-8") as f:
        return any(r["kim"] == "B" and r["bilesen"] == bilesen and r["ne"] == ne
                   and (r["not"] == ortak_not or r["not"].startswith(ortak_not + " · "))
                   for r in csv.DictReader(f))


def main():
    ap = argparse.ArgumentParser()
    alt = ap.add_subparsers(dest="komut", required=True)
    k = alt.add_parser("kos", help="bir koşuyu çalıştırır")
    k.add_argument("--etiket", required=True, help="koşunun adı, ör. gec-15")
    k.add_argument("--gec-orani", type=float, required=True, help="üreticiye verilen geç veri oranı (rapor için)")
    k.add_argument("--baslangic", required=True, help="üreticiden önce alınan bitiş ofsetleri: bolum:ofset,…")
    k.add_argument("--makine", required=True, help="bilgisayar, işlemci, RAM · Docker belleği ve CPU · Spark ayarı")
    k.add_argument("--zaman-asimi", type=int, default=1800, help="koşunun son ofsetine ulaşmak için en uzun bekleme (s)")
    b = alt.add_parser("bildir", help="üretici bitince koşunun son ofsetini çalışan işe bildirir")
    b.add_argument("--etiket", required=True)
    b.add_argument("--bitis", required=True, help="üreticiden sonra alınan bitiş ofsetleri: bolum:ofset,…")
    b.add_argument("--gonderilen", type=int, default=None, help="üreticinin 'toplam … olay' satırındaki sayı")
    y = alt.add_parser("yeniden-kur", help="checkpoint'e dayalı ölçümleri deney çalıştırmadan yeniden hesaplar")
    y.add_argument("--etiket", nargs="+", required=True, help="sonuclar.json'daki koşu adları")
    for p in (k, y):
        p.add_argument("--rapor", default="/kit/kanit/akis-watermark-deneyi.txt")
        p.add_argument("--csv", default="/kit/kanit/olcum/olcum-B.csv")
    a = ap.parse_args()
    {"kos": kos, "bildir": bildir, "yeniden-kur": yeniden_kur}[a.komut](a)


if __name__ == "__main__":
    main()
