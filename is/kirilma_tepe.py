# -*- coding: utf-8 -*-
"""Kırılma deneyi (C): tepe yük. Akış işi yük arttıkça ne zaman geride kalır, durumu ne kadar bellek tutar?

Akış işi, hattın asıl sorgusuyla aynı stateful adımları yapar:
  Kafka 'sensorler' → JSON ayrıştırma → watermark 28 dk → tekrar ayıklama (bütün alanlar, toplu hatla aynı tanım)
  → 1 dk pencere × sensör: olay ve anomali (titreşim ≥ 1,0) sayımı → çıktı modu update, tetikleme 10 s.
Çıktı 'noop' sink'ine gider: ölçülen şey işleme hızı ve durum, yazma maliyeti değil.

Bir koşu (iki terminal):
  1) docker compose exec spark spark-submit is/kirilma_tepe.py kos --etiket hiz-200 --hiz 200 \
         --makine "<bilgisayar · Docker belleği ve CPU · Spark local[*], driver 1g>"
     "HAZIR" satırını bekleyin.
  2) docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --hiz 200 --sure 180
  İş, ilk veriden sonra arka arkaya 3 boş batch görünce (üretici bitti ve kuyruk eridi) ya da zaman aşımında durur.

Çıktılar:
  kanit/kirilma-tepe/ilerleme-<etiket>.json   Spark'ın bütün ilerleme kayıtları (StreamingQueryProgress)
  kanit/kirilma-deneyi-tepe.txt               bütün koşuların özet tablosu (her koşuda yeniden yazılır)
  kanit/olcum/olcum-C.csv                     özet ölçüm satırları
"""
import argparse, csv, datetime, glob, json, os, statistics, time

KONU = "sensorler"
WATERMARK_DK = 28
TETIKLEME_SN = 10
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
KLASOR = "/kit/kanit/kirilma-tepe"
RAPOR = "/kit/kanit/kirilma-deneyi-tepe.txt"
CSV = "/kit/kanit/olcum/olcum-C.csv"
CSV_BASLIK = ["kim", "bilesen", "ne", "kac_kez", "sonuc", "birim", "makine", "tarih", "not"]


def kos(a):
    from pyspark.sql import SparkSession, functions as F

    spark = (SparkSession.builder.appName(f"kirilma-tepe-{a.etiket}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.streaming.numRecentProgressUpdates", "100000")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    ham = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("subscribe", KONU)
           .option("startingOffsets", "latest")
           .load())
    olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
               .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
    akis = olaylar.withWatermark("olay_zamani", f"{WATERMARK_DK} minutes")
    if not a.tekrar_ayiklama_yok:
        akis = akis.dropDuplicates(["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"])
    sayim = (akis.groupBy(F.window("olay_zamani", "1 minute"), F.col("sensor_id"))
             .agg(F.count("*").alias("olay"), F.sum(F.when(F.col("titresim") >= 1.0, 1).otherwise(0)).alias("anomali")))

    checkpoint = f"/tmp/kirilma-tepe/checkpoint-{a.etiket}-{int(time.time())}"
    q = (sayim.writeStream.outputMode("update").format("noop")
         .option("checkpointLocation", checkpoint)
         .trigger(processingTime=f"{TETIKLEME_SN} seconds").start())

    try:
        while q.lastProgress is None:
            if not q.isActive:
                raise SystemExit(f"sorgu başlamadan durdu: {q.exception()}")
            time.sleep(1)
        print(f"HAZIR · etiket {a.etiket} · şimdi üreticiyi --hiz {a.hiz} ile başlatın", flush=True)
        sinir = time.time() + a.zaman_asimi
        veri_goruldu, bos_ardisik, gorulen = False, 0, 0
        while True:
            if not q.isActive:
                raise SystemExit(f"sorgu durdu: {q.exception()}")
            kayitlar = q.recentProgress
            for p in kayitlar[gorulen:]:
                if p["numInputRows"] > 0:
                    veri_goruldu, bos_ardisik = True, 0
                    print(f"  batch {p['batchId']:>4} · girdi {p['numInputRows']:>7} · "
                          f"işleme {p['durationMs'].get('triggerExecution', 0) / 1000:6.1f} s · "
                          f"işlenen {p.get('processedRowsPerSecond', 0):8.0f} satır/s", flush=True)
                elif veri_goruldu:
                    bos_ardisik += 1
            gorulen = len(kayitlar)
            if veri_goruldu and bos_ardisik >= 3:
                break
            if time.time() > sinir:
                print("zaman aşımı: iş kuyruğu eritemedi (kırılma belirtisi), durduruluyor", flush=True)
                break
            time.sleep(2)
    finally:
        q.stop()
        os.makedirs(KLASOR, exist_ok=True)
        yol = f"{KLASOR}/ilerleme-{a.etiket}.json"
        with open(yol, "w", encoding="utf-8") as f:
            json.dump({"etiket": a.etiket, "hiz": a.hiz, "makine": a.makine,
                       "tekrar_ayiklama": not a.tekrar_ayiklama_yok,
                       "tarih": datetime.date.today().isoformat(), "ilerleme": q.recentProgress},
                      f, ensure_ascii=False, indent=1)
        print(f"ilerleme kayıtları: {yol}", flush=True)
    rapor()


def ofset_toplami(deger):
    if isinstance(deger, str):
        deger = json.loads(deger)
    return sum(int(o) for o in ((deger or {}).get(KONU, {}) or {}).values())


def ozet(kayit):
    veri = [p for p in kayit["ilerleme"] if p["numInputRows"] > 0]
    if not veri:
        return None
    sure = [p["durationMs"].get("triggerExecution", 0) / 1000 for p in veri]
    girdi = sum(p["numInputRows"] for p in veri)
    ilk = datetime.datetime.fromisoformat(veri[0]["timestamp"].replace("Z", "+00:00"))
    son = datetime.datetime.fromisoformat(veri[-1]["timestamp"].replace("Z", "+00:00"))
    gecen = max((son - ilk).total_seconds() + TETIKLEME_SN, 1)
    birikme = []
    for p in veri:
        k = p["sources"][0]
        if k.get("latestOffset") is not None and k.get("endOffset") is not None:
            birikme.append(ofset_toplami(k["latestOffset"]) - ofset_toplami(k["endOffset"]))
    durum = {}
    for p in veri:
        for i, s in enumerate(p.get("stateOperators", [])):
            ad = f"{i}:{s.get('operatorName', 'durum')}"
            d = durum.setdefault(ad, {"satir": 0, "bayt": 0})
            d["satir"] = max(d["satir"], s.get("numRowsTotal", 0))
            d["bayt"] = max(d["bayt"], s.get("memoryUsedBytes", 0))
    return {
        "etiket": kayit["etiket"], "hiz": kayit["hiz"], "makine": kayit["makine"], "tarih": kayit["tarih"],
        "batch": len(veri), "girdi": girdi, "gozlenen_hiz": girdi / gecen,
        "ort_giris": statistics.mean(p.get("inputRowsPerSecond", 0) for p in veri),
        "ort_islenen": statistics.mean(p.get("processedRowsPerSecond", 0) for p in veri),
        "sure_medyan": statistics.median(sure), "sure_max": max(sure),
        "uzun_batch": sum(1 for s in sure if s > TETIKLEME_SN),
        "birikme_max": max(birikme) if birikme else None, "durum": durum,
    }


def rapor():
    kayitlar = []
    for yol in sorted(glob.glob(f"{KLASOR}/ilerleme-*.json")):
        with open(yol, encoding="utf-8") as f:
            o = ozet(json.load(f))
        if o:
            kayitlar.append(o)
    kayitlar.sort(key=lambda o: o["hiz"])
    s = ["Kırılma deneyi (C) · tepe yük · akış işi: watermark 28 dk · tekrar ayıklama · 1 dk pencere × sensör",
         f"tetikleme {TETIKLEME_SN} s · çıktı modu update · noop sink · Bütün saatler UTC",
         "Bir batch'in işleme süresi tetikleme aralığını (10 s) aşarsa iş gelen veriye yetişemiyor demektir.", ""]
    s.append(f"{'etiket':<10}{'hedef':>7}{'gözlenen':>10}{'ort.giriş':>11}{'ort.işlenen':>13}"
             f"{'süre med':>10}{'süre max':>10}{'>10 s':>7}{'birikme max':>13}")
    for o in kayitlar:
        s.append(f"{o['etiket']:<10}{o['hiz']:>7}{o['gozlenen_hiz']:>10.0f}{o['ort_giris']:>11.0f}"
                 f"{o['ort_islenen']:>13.0f}{o['sure_medyan']:>9.1f}s{o['sure_max']:>9.1f}s"
                 f"{o['uzun_batch']:>4}/{o['batch']:<3}{(o['birikme_max'] if o['birikme_max'] is not None else '-'):>12}")
    s += ["", "hedef: üreticiye verilen --hiz · gözlenen: işin okuduğu kayıt ÷ geçen süre (olay/s)",
          "birikme: Kafka'daki son ofset − batch'in okuduğu son ofset (kayıt); büyüyorsa iş geride kalıyor", "",
          "Durum (state) belleği: koşu boyunca en büyük değer"]
    for o in kayitlar:
        for ad, d in o["durum"].items():
            bs = f" · {d['bayt'] / d['satir']:.0f} B/satır" if d["satir"] else ""
            s.append(f"  {o['etiket']:<10}{ad:<28} {d['satir']:>9} satır · {d['bayt'] / 1e6:8.1f} MB{bs}")
    s += ["", "Makine:"] + sorted({f"  {o['makine']}" for o in kayitlar})
    os.makedirs(os.path.dirname(RAPOR), exist_ok=True)
    with open(RAPOR, "w", encoding="utf-8") as f:
        f.write("\n".join(s) + "\n")
    print("\n".join(s))
    csv_yaz(kayitlar)


def csv_yaz(kayitlar):
    mevcut = []
    if os.path.exists(CSV) and os.path.getsize(CSV) > 0:
        with open(CSV, newline="", encoding="utf-8") as f:
            mevcut = [r for r in csv.DictReader(f) if not r["ne"].startswith("tepe yük")]
    yeni = []
    for o in kayitlar:
        def satir(ne, sonuc, birim, kac=o["batch"]):
            yeni.append({"kim": "C", "bilesen": "Z11", "ne": f"tepe yük {o['etiket']} · {ne}", "kac_kez": kac,
                         "sonuc": sonuc, "birim": birim, "makine": o["makine"], "tarih": o["tarih"],
                         "not": "kanit/kirilma-deneyi-tepe.txt"})
        satir("gözlenen giriş hızı", f"{o['gozlenen_hiz']:.0f}", "olay/s", 1)
        satir("ortalama processedRowsPerSecond", f"{o['ort_islenen']:.0f}", "satır/s")
        satir("batch işleme süresi medyan", f"{o['sure_medyan']:.1f}", "s")
        satir("batch işleme süresi en büyük", f"{o['sure_max']:.1f}", "s")
        satir("10 s'yi aşan batch", o["uzun_batch"], "batch")
        for ad, d in o["durum"].items():
            satir(f"durum {ad} en büyük", f"{d['bayt'] / 1e6:.1f}", "MB", 1)
    with open(CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_BASLIK)
        w.writeheader()
        w.writerows(mevcut + yeni)


def main():
    ap = argparse.ArgumentParser()
    alt = ap.add_subparsers(dest="komut")
    k = alt.add_parser("kos")
    k.add_argument("--etiket", required=True)
    k.add_argument("--hiz", type=int, required=True, help="üreticiye verilecek --hiz (rapor için)")
    k.add_argument("--makine", required=True)
    k.add_argument("--zaman-asimi", type=int, default=900)
    k.add_argument("--tekrar-ayiklama-yok", action="store_true")
    alt.add_parser("rapor")
    a = ap.parse_args()
    if a.komut == "rapor":
        rapor()
    else:
        kos(a)


if __name__ == "__main__":
    main()
