# -*- coding: utf-8 -*-
"""Yeniden başlatma deneyi: akış işi (is/akis_iskelet.py --cikti s3) çalışırken sürücüsü öldürülür ve aynı
komutla aynı checkpoint üzerinden yeniden başlatılır. Bu betik deneyi yürütmez; iş durdurulduğunda ve deney
bittiğinde checkpoint ile Delta tablolarının durumunu okur, sonucu Kafka ofset aralığından bağımsız olarak
yeniden hesaplanan sayımlarla karşılaştırır.

Deney (geç veri kapalı; KOK = s3a://islenmis/akis-deney/yeniden-baslatma, boş bir kök):
  1) Konunun bitiş ofsetleri alınır (deneyin başlangıç ofseti B):
     docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler
  2) İş başlatılır; iki checkpoint'te offsets/ görünene kadar beklenir:
     docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti s3 --kok KOK --baslangic B
  3) Üretici:  docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot \
                   --hiz 50 --sure 300 --gec-orani 0
  4) ~120. saniyede sürücü JVM'i (SparkSubmit … akis_iskelet.py) spark konteynerinde PID ile kill -9 edilir.
     Hemen ardından durum okunur:  docker compose exec spark spark-submit is/akis_yeniden_baslatma.py durum \
                                       --kok KOK --etiket durdurma
  5) Durdurmadan 60 s sonra 2. adımdaki komut aynen yeniden çalıştırılır (--baslangic checkpoint varken yok sayılır).
  6) Üretici bitip iki sorgu konunun ucuna ulaşınca bitiş ofseti E alınır, iş durdurulur ve denetlenir:
     docker compose exec spark spark-submit is/akis_yeniden_baslatma.py denetim --kok KOK --konu sensorler \
         --baslangic B --bitis E --durdurma-etiketi durdurma --rapor kanit/akis-yeniden-baslatma.txt

Ayrı tutulan iki olgu:
  · aynı batch'in ikinci kez yazılması: bir batch_id'nin birden çok Delta commit'inde görünmesi (commit başına
    batch_id kümesi, _delta_log'daki add kayıtları ile veri dosyalarından);
  · aynı pencerenin sonraki batch'lerde güncellenmesi (update modu): aynı anahtar, farklı batch_id. Olağandır.
Yeniden çalışan batch: durdurma anında checkpoint'te offsets/ dosyası olup commits/ dosyası olmayan batch.
Spark yeniden başlarken bu batch'i aynı ofset aralığıyla yeniden çalıştırır.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, Window, functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sorgular import ANOMALI_ESIK, SEMA   # noqa: E402  akış işiyle aynı şema ve anomali tanımı

SORGULAR = ("s3_anomali", "s4_sessizlik")
CHECKPOINT_ADI = {"s3_anomali": "s3", "s4_sessizlik": "s4"}
TEKRAR_ANAHTARI = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]   # akış işindekiyle aynı
WATERMARK_DK = 28


def oturum():
    spark = (SparkSession.builder.appName("akis-yeniden-baslatma")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def saat(ms):
    if ms is None:
        return "-"
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def ofset_metni(ofsetler):
    return ",".join(f"{b}:{ofsetler[b]}" for b in sorted(ofsetler, key=int))


def ofset_coz(metin):
    return {b: int(o) for b, o in (p.split(":") for p in metin.split(","))}


# ── Checkpoint ve Delta okuma ──────────────────────────────────────────────
def dosya_sistemi(spark, yol):
    jyol = spark._jvm.org.apache.hadoop.fs.Path(yol)
    return jyol.getFileSystem(spark._jsc.hadoopConfiguration()), jyol


def klasor_listesi(spark, yol):
    """{ad: değişme zamanı (ms)}; gizli ve geçici dosyalar hariç."""
    fs, jyol = dosya_sistemi(spark, yol)
    if not fs.exists(jyol):
        return {}
    return {st.getPath().getName(): st.getModificationTime() for st in fs.listStatus(jyol)
            if not st.getPath().getName().startswith((".", "_"))}


def checkpoint_durumu(spark, checkpoint, konu):
    """Her batch için offsets/ dosyasının bitiş ofsetleri ve dosya zamanları, commits/ dosya zamanları."""
    offsets_zaman = klasor_listesi(spark, f"{checkpoint}/offsets")
    commits_zaman = klasor_listesi(spark, f"{checkpoint}/commits")
    icerik = dict(spark.sparkContext.wholeTextFiles(f"{checkpoint}/offsets").collect()) if offsets_zaman else {}
    batchler = {}
    for yol, metin in icerik.items():
        ad = yol.rsplit("/", 1)[-1]
        if not ad.isdigit():
            continue
        satirlar = metin.strip().splitlines()          # v1 · batch üst bilgisi · kaynak ofsetleri
        bitis = json.loads(satirlar[2])[konu]
        batchler[int(ad)] = {"bitis": {b: int(o) for b, o in bitis.items()},
                             "batch_zamani_ms": json.loads(satirlar[1]).get("batchTimestampMs"),
                             "offsets_dosya_ms": offsets_zaman.get(ad),
                             "commits_dosya_ms": commits_zaman.get(ad)}
    return batchler


def delta_commitleri(spark, tablo):
    """Delta sürümü → txn sürümü (batch_id), commit zamanı, işlem ve veri dosyalarındaki batch_id kümesi."""
    fs, jyol = dosya_sistemi(spark, f"{tablo}/_delta_log")
    if not fs.exists(jyol):
        return {}
    log = (spark.read.json(f"{tablo}/_delta_log/*.json")
           .withColumn("surum", F.regexp_extract(F.input_file_name(), r"(\d+)\.json$", 1).cast("long")))
    commitler = {}
    for r in log.filter(F.col("commitInfo").isNotNull()).select(
            "surum", "commitInfo.timestamp", "commitInfo.operation").collect():
        commitler[r.surum] = {"surum": r.surum, "zaman_ms": r.timestamp, "islem": r.operation,
                              "txn": None, "dosyalar": [], "batch_idler": []}
    if "txn" in log.columns:
        for r in log.filter(F.col("txn").isNotNull()).select("surum", "txn.appId", "txn.version").collect():
            commitler[r.surum]["txn"] = r.version
            commitler[r.surum]["txn_app"] = r.appId
    dosya_surum = {}
    for r in log.filter(F.col("add").isNotNull()).select("surum", "add.path").collect():
        commitler[r.surum]["dosyalar"].append(r.path)
        dosya_surum[r.path.rsplit("/", 1)[-1]] = r.surum
    if dosya_surum:
        veri = (spark.read.parquet(tablo).select("batch_id", F.input_file_name().alias("dosya"))
                .groupBy("dosya").agg(F.collect_set("batch_id").alias("idler")).collect())
        for r in veri:
            surum = dosya_surum.get(r.dosya.rsplit("/", 1)[-1])
            if surum is not None:
                commitler[surum]["batch_idler"] = sorted(set(commitler[surum]["batch_idler"]) | set(r.idler))
    return commitler


def durum_oku(spark, kok, konu):
    return {ad: {"checkpoint": {str(k): v for k, v in
                                checkpoint_durumu(spark, f"{kok}/_checkpoint/{CHECKPOINT_ADI[ad]}", konu).items()},
                 "delta": {str(k): v for k, v in delta_commitleri(spark, f"{kok}/{ad}").items()}}
            for ad in SORGULAR}


def json_yaz(spark, yol, veri):
    fs, jyol = dosya_sistemi(spark, yol)
    akim = fs.create(jyol, True)
    akim.write(bytearray(json.dumps(veri, ensure_ascii=False, indent=1).encode("utf-8")))
    akim.close()


def json_oku(spark, yol):
    return json.loads(spark.read.text(yol, wholetext=True).first()[0])


def durum(a):
    spark = oturum()
    an_ms = int(datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000)
    veri = {"etiket": a.etiket, "okuma_ms": an_ms, "sorgular": durum_oku(spark, a.kok, a.konu)}
    json_yaz(spark, f"{a.kok}/_deney/durum-{a.etiket}.json", veri)
    print(f"durum '{a.etiket}' okundu ({saat(an_ms)} UTC) → {a.kok}/_deney/durum-{a.etiket}.json")
    for ad, d in veri["sorgular"].items():
        cp = {int(k): v for k, v in d["checkpoint"].items()}
        tamam = [b for b, v in cp.items() if v["commits_dosya_ms"] is not None]
        acik = sorted(b for b, v in cp.items() if v["commits_dosya_ms"] is None)
        txn = sorted(v["txn"] for v in d["delta"].values() if v["txn"] is not None)
        print(f"  {ad}: offsets/ son {max(cp) if cp else '-'} · commits/ son {max(tamam) if tamam else '-'} · "
              f"commits/ dosyası olmayan {acik or 'yok'} · Delta commit {len(d['delta'])} · son txn "
              f"{txn[-1] if txn else '-'}")


# ── Denetim ────────────────────────────────────────────────────────────────
def kafka_araligi(spark, konu, baslangic, bitis):
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", konu)
            .option("startingOffsets", json.dumps({konu: baslangic}))
            .option("endingOffsets", json.dumps({konu: bitis})).load())


def batch_girdileri(cp, baslangic):
    """Batch başına okunan kayıt: bitiş ofseti − bir önceki batch'in bitiş ofseti (ilk batch: --baslangic)."""
    onceki, girdiler = dict(baslangic), {}
    for b in sorted(cp):
        bitis = cp[b]["bitis"]
        girdiler[b] = sum(bitis[p] - onceki.get(p, 0) for p in bitis)
        onceki = bitis
    return girdiler


def sorgu_denetimi(ad, durdurma, son, baslangic, bitis, cikti):
    yaz = cikti.append
    cp_d = {int(k): v for k, v in durdurma["checkpoint"].items()}
    cp = {int(k): v for k, v in son["checkpoint"].items()}
    dl_d = {int(k): v for k, v in durdurma["delta"].items()}
    dl = {int(k): v for k, v in son["delta"].items()}
    sonuc = {}

    tamam_d = sorted(b for b, v in cp_d.items() if v["commits_dosya_ms"] is not None)
    yeniden = sorted(b for b, v in cp_d.items() if v["commits_dosya_ms"] is None)
    son_tamam = tamam_d[-1] if tamam_d else None
    txn_d = {v["txn"]: v for v in dl_d.values() if v["txn"] is not None}
    yaz(f"── {ad}")
    yaz(f"  Durdurma anında checkpoint: offsets/ 0…{max(cp_d) if cp_d else '-'} · commits/ son {son_tamam} · "
        f"commits/ dosyası olmayan batch: {yeniden or 'yok'}")
    yaz(f"  Durdurma anında Delta: {len(dl_d)} commit · txn (batch_id) en büyük "
        f"{max(txn_d) if txn_d else '-'}")

    # Yeniden başlatmada okunan ilk ofset = durdurma anında tamamlanmış son batch'in bitiş ofseti olmalı.
    ilk_yeni = (son_tamam + 1) if son_tamam is not None else 0
    beklenen_bas = cp_d[son_tamam]["bitis"] if son_tamam is not None else baslangic
    yaz(f"  Tamamlanmış son batch {son_tamam}, bitiş ofseti {ofset_metni(beklenen_bas)}")
    for b in yeniden:
        once, sonra = cp_d[b], cp.get(b)
        ayni_ofset = sonra is not None and sonra["bitis"] == once["bitis"]
        ayni_dosya = sonra is not None and sonra["offsets_dosya_ms"] == once["offsets_dosya_ms"]
        yaz(f"  Batch {b} (durdurmada offsets/ var, commits/ yok):")
        yaz(f"    offsets/{b} bitiş {ofset_metni(once['bitis'])} · durdurmadan sonra içerik aynı: "
            f"{'evet' if ayni_ofset else 'HAYIR'} · dosya yeniden yazılmadı: {'evet' if ayni_dosya else 'HAYIR'}")
        yaz(f"    commits/{b}: durdurmada yok → sonra {saat(sonra and sonra['commits_dosya_ms'])} UTC")
        dlt_once = [v for v in dl_d.values() if v["txn"] == b]
        dlt_son = [v for v in dl.values() if v["txn"] == b]
        if dlt_once:
            yaz(f"    Delta: txn {b} durdurmadan ÖNCE yazılmıştı (sürüm {dlt_once[0]['surum']}, "
                f"{saat(dlt_once[0]['zaman_ms'])} UTC); deney sonunda txn {b} taşıyan commit sayısı {len(dlt_son)}")
        else:
            yaz(f"    Delta: txn {b} durdurmada yoktu; deney sonunda txn {b} taşıyan commit sayısı {len(dlt_son)}"
                + (f" (sürüm {dlt_son[0]['surum']}, {saat(dlt_son[0]['zaman_ms'])} UTC)" if dlt_son else ""))
        sonuc.setdefault("yeniden_calisan", []).append(
            {"batch": b, "ofset_ayni": ayni_ofset, "commit_sonra": sonra is not None and
             sonra["commits_dosya_ms"] is not None, "delta_once": bool(dlt_once), "delta_son": len(dlt_son)})
    if not yeniden:
        yeni = cp.get(ilk_yeni)
        yaz(f"  Yeniden çalışan batch yok. Yeniden başlatmadaki ilk batch {ilk_yeni}: okumaya "
            f"{ofset_metni(beklenen_bas)} ofsetinden başladı (= batch {son_tamam}'in bitişi), "
            f"offsets/{ilk_yeni} yazılma {saat(yeni and yeni['offsets_dosya_ms'])} UTC")

    # Ofset zinciri: batch numaraları 0'dan ardışık; her bölümde bitiş ofseti başlangıçtan ve önceki batch'ten
    # geri gitmez; son batch'in bitişi bölüm bölüm deney bitişine eşit. Her batch bir öncekinin bitişinden
    # okuduğu için bu üç koşul aralığın boşluksuz ve örtüşmesiz okunduğunu gösterir.
    girdiler = batch_girdileri(cp, baslangic)
    son_batch = max(cp)
    toplam = sum(girdiler.values())
    aralik = sum(bitis[p] - baslangic[p] for p in bitis)
    ardisik = sorted(cp) == list(range(son_batch + 1))
    gerileme, onceki = [], dict(baslangic)
    for b in sorted(cp):
        for p in sorted(set(onceki) | set(cp[b]["bitis"]), key=int):
            if p not in cp[b]["bitis"] or cp[b]["bitis"][p] < onceki.get(p, 0):
                gerileme.append(f"batch {b} bölüm {p}")
        onceki = cp[b]["bitis"]
    bolum_uyusmayan = [p for p in sorted(set(bitis) | set(cp[son_batch]["bitis"]), key=int)
                       if cp[son_batch]["bitis"].get(p) != bitis.get(p)]
    yaz(f"  Deney sonu: offsets/ batch 0…{son_batch} ardışık: {'evet' if ardisik else 'HAYIR ' + str(sorted(cp))} · "
        f"commits/ dosyası eksik batch: {[b for b, v in cp.items() if v['commits_dosya_ms'] is None] or 'yok'}")
    yaz(f"  Bölüm ofseti geri giden batch: {gerileme or 'yok'} · son batch bitiş {ofset_metni(cp[son_batch]['bitis'])}"
        f" bölüm bölüm deney bitişine eşit: {'evet' if not bolum_uyusmayan else 'HAYIR, bölüm ' + str(bolum_uyusmayan)}")
    yaz(f"  Batch'lerin okuduğu kayıt toplamı {toplam} · Kafka aralığı {aralik}")

    # Delta: commit başına batch_id kümesi ve txn.
    txn_sayisi = {}
    for v in dl.values():
        if v["txn"] is not None:
            txn_sayisi[v["txn"]] = txn_sayisi.get(v["txn"], 0) + 1
    birden_cok_commit = sorted(b for b, n in txn_sayisi.items() if n > 1)
    veri_id_commit = {}
    for v in dl.values():
        for b in v["batch_idler"]:
            veri_id_commit.setdefault(b, []).append(v["surum"])
    veride_cok = sorted(b for b, s in veri_id_commit.items() if len(s) > 1)
    tutarsiz = [v["surum"] for v in dl.values() if v["batch_idler"] != ([v["txn"]] if v["txn"] is not None else [])]
    yaz(f"  Delta commit {len(dl)} (sürüm 0…{max(dl)}) · hepsi WRITE/append: "
        f"{'evet' if all(v['islem'] == 'WRITE' for v in dl.values()) else 'HAYIR'} · "
        f"her commit tek batch_id taşıyor ve txn = batch_id: {'evet' if not tutarsiz else 'HAYIR ' + str(tutarsiz)}")
    yaz(f"  Birden çok Delta commit'inde görünen batch_id: txn'e göre {birden_cok_commit or 'yok'} · "
        f"veri dosyalarına göre {veride_cok or 'yok'}")
    yazilmayan = sorted(b for b in cp if b not in txn_sayisi)
    veri_alan_yazilmayan = [b for b in yazilmayan if girdiler[b] > 0]
    yaz(f"  Delta'ya yazılmayan tamamlanmış batch: {yazilmayan or 'yok'} · bunlardan kayıt okumuş olan: "
        f"{veri_alan_yazilmayan or 'yok'}")
    sonuc.update({"birden_cok_commit": birden_cok_commit, "veride_cok": veride_cok,
                  "veri_alan_yazilmayan": veri_alan_yazilmayan,
                  "zincir_tamam": ardisik and not gerileme and not bolum_uyusmayan and toplam == aralik})
    return sonuc


def denetim(a):
    spark = oturum()
    baslangic, bitis = ofset_coz(a.baslangic), ofset_coz(a.bitis)
    durdurma = json_oku(spark, f"{a.kok}/_deney/durum-{a.durdurma_etiketi}.json")
    son = {"okuma_ms": int(datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000),
           "sorgular": durum_oku(spark, a.kok, a.konu)}
    json_yaz(spark, f"{a.kok}/_deney/durum-son.json", {"etiket": "son", **son})

    cikti = []
    yaz = cikti.append
    yaz(f"Yeniden başlatma deneyi · konu {a.konu} · kök {a.kok} · geç veri kapalı (--gec-orani 0)")
    yaz(f"İş: is/akis_iskelet.py --cikti s3 (watermark {WATERMARK_DK} dk, 10 dk/1 dk pencere, tetikleme 10 s, "
        f"foreachBatch → Delta append, txnAppId = tablo yolu, txnVersion = batch_id)")
    if a.makine:
        yaz(f"Makine: {a.makine}")
    yaz("Bütün saatler UTC'dir.")
    yaz("")
    yaz(f"── Kafka ofset aralığı (bitiş hariç): {ofset_metni(baslangic)} → {ofset_metni(bitis)}")
    if a.zaman_cizelgesi:
        yaz("")
        yaz("── Zaman çizelgesi ve komutlar")
        with open(a.zaman_cizelgesi, encoding="utf-8") as f:
            cikti.extend("  " + s.rstrip() for s in f if s.strip())
    yaz(f"  durdurma sonrası durum okundu: {saat(durdurma['okuma_ms'])} · deney sonu durum: {saat(son['okuma_ms'])}")
    yaz("")

    sonuclar = {}
    for ad in SORGULAR:
        sonuclar[ad] = sorgu_denetimi(ad, durdurma["sorgular"][ad], son["sorgular"][ad], baslangic, bitis, cikti)
        yaz("")

    # ── Kafka aralığından bağımsız yeniden hesap
    kafka = kafka_araligi(spark, a.konu, baslangic, bitis).cache()
    okunan = kafka.count()
    govde_tekrar = okunan - kafka.select("value").distinct().count()
    olaylar = (kafka.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                            F.col("timestamp").alias("kafka_zamani"))
               .select("o.*", "kafka_zamani").withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
               .filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())).cache()
    gecerli = olaylar.count()
    tekil = olaylar.dropDuplicates(TEKRAR_ANAHTARI).cache()
    tekil_sayi = tekil.count()
    en_buyuk = tekil.agg(F.max("olay_zamani")).first()[0]
    gec = tekil.filter(F.col("olay_zamani") < F.lit(en_buyuk) - F.expr(f"interval {WATERMARK_DK} minutes")).count()
    yaz("── Kafka aralığından bağımsız yeniden hesap")
    yaz(f"  okunan kayıt {okunan} · aynı gövdeyle tekrar eden kayıt (doğrudan sayım) {govde_tekrar} · "
        f"geçerli (sensor_id ve olay_zamani dolu) {gecerli} · 6 alana göre tekil {tekil_sayi} "
        f"(ayıklanan {gecerli - tekil_sayi})")
    yaz(f"  en büyük olay_zamani {en_buyuk} · bundan {WATERMARK_DK} dk eski tekil olay {gec}")

    s3 = spark.read.format("delta").load(f"{a.kok}/s3_anomali")
    anahtar = ["pencere_baslangic", "sensor_id"]
    satir_sayisi = s3.count()
    anahtar_sayisi = s3.select(*anahtar).distinct().count()
    ayni_batch_cift = s3.groupBy(*anahtar, "batch_id").count().filter("count > 1").count()
    guncel = (s3.withColumn("_sira", F.row_number().over(Window.partitionBy(*anahtar).orderBy(F.desc("batch_id"))))
              .filter("_sira = 1").drop("_sira"))
    ref = (tekil.groupBy(F.window("olay_zamani", "10 minutes", "1 minute"), "sensor_id")
           .agg(F.count("*").alias("r_olay"), F.count("titresim").alias("r_olcum"),
                F.sum((F.col("titresim") >= ANOMALI_ESIK).cast("int")).alias("r_anomali"))
           .select(F.col("window.start").alias("pencere_baslangic"), "sensor_id", "r_olay", "r_olcum", "r_anomali"))
    k = ref.join(guncel, anahtar, "full").cache()
    eksik = k.filter(F.col("olay").isNull()).count()
    fazla = k.filter(F.col("r_olay").isNull()).count()
    farkli = k.filter(F.col("olay").isNotNull() & F.col("r_olay").isNotNull() &
                      ((F.col("olay") != F.col("r_olay")) | (F.col("olcum") != F.col("r_olcum")) |
                       (F.col("anomali") != F.col("r_anomali")))).count()
    toplamlar = guncel.agg(F.sum("olay"), F.sum("anomali")).first()
    ref_toplam = ref.agg(F.sum("r_olay"), F.sum("r_anomali")).first()
    yaz(f"  S3 (s3_anomali): {satir_sayisi} satır, {anahtar_sayisi} farklı (pencere, sensör); "
        f"{satir_sayisi - anahtar_sayisi} satır aynı anahtarın sonraki batch'lerdeki güncellemesi (update modu)")
    yaz(f"    aynı (pencere, sensör, batch_id) birden çok satır: {ayni_batch_cift}")
    yaz(f"    son değer (anahtar başına en büyük batch_id) ↔ yeniden hesap: referans {ref.count()} anahtar · "
        f"çıktıda olmayan {eksik} · referansta olmayan {fazla} · sayımı farklı {farkli}")
    yaz(f"    Σ olay çıktı {toplamlar[0]} / referans {ref_toplam[0]} · Σ anomali çıktı {toplamlar[1]} / "
        f"referans {ref_toplam[1]} · eşik aşan anahtar {guncel.filter('esik_asildi').count()} "
        f"(kayan pencere: her olay 10 pencerede sayılır)")

    s4 = spark.read.format("delta").load(f"{a.kok}/s4_sessizlik")
    s4_son_batch = s4.agg(F.max("batch_id")).first()[0]
    s4_son = s4.filter(F.col("batch_id") == s4_son_batch)
    s4_ref = olaylar.groupBy("sensor_id").agg(F.max("olay_zamani").alias("r_son_olay"),
                                              F.max("kafka_zamani").alias("r_son_kafka"))
    k4 = s4_son.join(s4_ref, "sensor_id", "full")
    s4_fark = k4.filter(~F.col("son_olay_zamani").eqNullSafe(F.col("r_son_olay")) |
                        ~F.col("son_kafka_zamani").eqNullSafe(F.col("r_son_kafka"))).count()
    yaz(f"  S4 (s4_sessizlik) son batch {s4_son_batch}: {s4_son.count()} satır, "
        f"{s4_son.select('sensor_id').distinct().count()} sensör, sessiz {s4_son.filter('sessiz').count()} · "
        f"sensör başına son olay/Kafka zamanı yeniden hesaptan farklı: {s4_fark}")
    yaz("")

    # ── Sonuç
    yaz("── Sonuç")
    for ad, s in sonuclar.items():
        yeniden = s.get("yeniden_calisan", [])
        if not yeniden:
            yaz(f"  {ad}: durdurmada yarım batch yoktu; iş yeniden başlarken aynı batch'i tekrar işlemedi, "
                f"tamamlanmış son batch'in bitiş ofsetinden devam etti (checkpoint'ten devam).")
        for y in yeniden:
            # "Aynı ofset aralığıyla yeniden çalıştı" yalnız offsets/N değişmediyse ve commits/N yeniden
            # başlatmadan sonra yazıldıysa söylenebilir.
            if not (y["ofset_ayni"] and y["commit_sonra"]):
                yaz(f"  {ad}: batch {y['batch']} yeniden çalışması doğrulanamadı: offsets/{y['batch']} aynı "
                    f"{'evet' if y['ofset_ayni'] else 'HAYIR'} · commits/{y['batch']} sonra yazıldı "
                    f"{'evet' if y['commit_sonra'] else 'HAYIR'} · Delta'da durdurmadan önce "
                    f"{'var' if y['delta_once'] else 'yok'}, sonda {y['delta_son']} commit.")
            elif y["delta_once"] and y["delta_son"] == 1:
                yaz(f"  {ad}: batch {y['batch']} Delta'ya yazılmışken checkpoint'e işlenmeden durduruldu; yeniden "
                    f"başlatmada aynı ofset aralığıyla yeniden çalıştı ve Delta ikinci commit'i yazmadı "
                    f"(txn {y['batch']} tek commit'te).")
            elif not y["delta_once"] and y["delta_son"] == 1:
                yaz(f"  {ad}: batch {y['batch']} Delta'ya yazılmadan durduruldu; yeniden başlatmada aynı ofset "
                    f"aralığıyla yeniden çalıştı ve bir kez yazıldı. Delta'nın txn ile tekrarı atlaması bu "
                    f"deneyde sınanmadı (yazılmış bir batch yeniden çalışmadı).")
            else:
                yaz(f"  {ad}: batch {y['batch']} için beklenmeyen durum: durdurmadan önce Delta'da "
                    f"{'var' if y['delta_once'] else 'yok'}, sonda {y['delta_son']} commit.")
        yaz(f"  {ad}: birden çok commit'te görünen batch_id {'yok' if not (s['birden_cok_commit'] or s['veride_cok']) else 'VAR'}"
            f" · ofset zinciri {'boşluksuz' if s['zincir_tamam'] else 'TUTARSIZ'}"
            f" · kayıt okuyup Delta'ya yazılmayan batch {'yok' if not s['veri_alan_yazilmayan'] else 'VAR'}")
    yaz(f"  S3 son değerleri Kafka aralığından yeniden hesapla: eksik {eksik} · fazla {fazla} · farklı {farkli}; "
        f"S4 son batch farkı {s4_fark}.")

    metin = "\n".join(cikti) + "\n"
    print(metin)
    if a.rapor:
        with open(a.rapor, "w", encoding="utf-8") as f:
            f.write(metin)
        print(f"rapor yazıldı: {a.rapor}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    alt = ap.add_subparsers(dest="komut", required=True)
    d = alt.add_parser("durum", help="checkpoint ve Delta durumunu okur, <kok>/_deney/durum-<etiket>.json'a yazar")
    d.add_argument("--kok", required=True)
    d.add_argument("--konu", default="sensorler")
    d.add_argument("--etiket", required=True)
    n = alt.add_parser("denetim", help="deney sonunda checkpoint, Delta ve Kafka aralığını karşılaştırır")
    n.add_argument("--kok", required=True)
    n.add_argument("--konu", default="sensorler")
    n.add_argument("--baslangic", required=True, help="deneyin başlangıç ofsetleri, ör. 0:100,1:90,2:120")
    n.add_argument("--bitis", required=True, help="deneyin bitiş ofsetleri (hariç)")
    n.add_argument("--durdurma-etiketi", default="durdurma")
    n.add_argument("--zaman-cizelgesi", help="deneyin komutlarını ve saatlerini içeren metin dosyası")
    n.add_argument("--makine", help="rapora yazılacak makine bilgisi")
    n.add_argument("--rapor", help="raporun yazılacağı dosya, ör. kanit/akis-yeniden-baslatma.txt")
    a = ap.parse_args()
    durum(a) if a.komut == "durum" else denetim(a)


if __name__ == "__main__":
    main()
