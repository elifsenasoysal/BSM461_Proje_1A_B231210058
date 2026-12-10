# -*- coding: utf-8 -*-
"""Akış gecikme dağılımı: Kafka kayıt zamanı − olay_zamani (watermark süresinin seçimine girdi).

Yalnızca verilen ofset aralığı okunur; konuda daha önce yazılmış kayıtlar ölçüme karışmaz.
Ofsetler üretici koşusundan hemen önce ve hemen sonra alınır:

  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler
  docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --hiz 50 --sure 300
  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensorler
  docker compose exec spark spark-submit is/akis_gecikme_olcumu.py \
      --baslangic 0:<ofset>,1:<ofset>,2:<ofset> --bitis 0:<ofset>,1:<ofset>,2:<ofset> \
      --gonderilen <toplam> --makine "<bilgisayar, işlemci, RAM · Docker belleği ve CPU · Spark ayarı>"

Kullanılan iki zaman damgası:
  kafka_zamani  Kafka kaydının timestamp alanı. Konu CreateTime kipinde olduğundan bu değeri üretici
                istemcisi (librdkafka) produce() çağrısı anında kendi saatinden yazar; broker'a varış anı
                değildir. Kayıtların timestampType alanı raporda ayrıca sayılır.
  olay_zamani   JSON gövdesindeki alan. Üretici zamanında olaylarda gönderim anını, geç olaylarda
                geriye kaydırılmış anı yazar.
İki değer aynı süreçte aynı sistem saatinden alındığı için fark saat kaymasını içermez.

Çıktı: rapor ekrana ve kanit/akis-gecikme-dagilimi.txt dosyasına; özet satırlar kanit/olcum/olcum-B.csv'ye.
Aynı konu ve ofset aralığının satırları CSV'de zaten varsa yeniden eklenmez. Veri olmadığı için
hesaplanamayan değerler raporda "hesaplanamadı" diye yazılır, CSV'ye yazılmaz.
"""
import argparse, csv, datetime, json, math, os

# Zamanında olaylarda fark yalnızca olay_zamani ile produce() çağrısı arasındaki süredir (ms düzeyi);
# üretici geç olayları en az 30 s geriye kaydırır. 1 s eşik iki grubu ayırır. Eşiğin iki yanındaki
# uç değerler raporda yazıldığı için ayrımın doğruluğu çıktıdan denetlenebilir.
GEC_ESIK_MS = 1_000
PENCERE_MS = 60_000                       # akış işindeki sabit pencere: 1 dk
WATERMARK_DK = [2, 10, 20, 28, 30]
CSV_BASLIK = ["kim", "bilesen", "ne", "kac_kez", "sonuc", "birim", "makine", "tarih", "not"]


# ── Hesap (Spark'tan bağımsız) ─────────────────────────────────────────────
def yuzdelik(sirali, oran):
    """En yakın sıra yöntemi; boş dizide değer yoktur (None)."""
    if not sirali:
        return None
    return sirali[max(0, math.ceil(oran * len(sirali)) - 1)]


def ozetle(olaylar):
    """olaylar: (kopya, kafka_ms, olay_ms) üçlüleri, her farklı olay için bir tane.

    Watermark tahmini: Spark pencereli toplamda bir satırı, penceresinin sonu watermark'a eşit ya da
    ondan küçükse atar. Watermark = görülen en büyük olay_zamani − W. Zamanında olaylar kesintisiz
    geldiği için görülen en büyük olay_zamani, kaydın Kafka zamanına eşit alınmıştır.
    """
    olay_sayisi = len(olaylar)
    gecikmeler = sorted(kafka_ms - olay_ms for _, kafka_ms, olay_ms in olaylar)
    zamaninda = [g for g in gecikmeler if g <= GEC_ESIK_MS]
    gec = [g for g in gecikmeler if g > GEC_ESIK_MS]
    kacan = {}
    for w in WATERMARK_DK:
        w_ms = w * 60_000
        olay_duzeyi = sum(1 for g in gecikmeler if g > w_ms)
        pencere = sum(1 for _, kafka_ms, olay_ms in olaylar
                      if (olay_ms // PENCERE_MS + 1) * PENCERE_MS <= kafka_ms - w_ms)
        kacan[w] = (olay_duzeyi, pencere)
    return {
        "olay_sayisi": olay_sayisi,
        "tekrar_kaydi": sum(kopya - 1 for kopya, _, _ in olaylar),
        "tekrarli_olay": sum(1 for kopya, _, _ in olaylar if kopya > 1),
        "en_cok_kopya": max((kopya for kopya, _, _ in olaylar), default=None),
        "kafka_ilk": min((k for _, k, _ in olaylar), default=None),
        "kafka_son": max((k for _, k, _ in olaylar), default=None),
        "gecikmeler": gecikmeler, "zamaninda": zamaninda, "gec": gec, "kacan": kacan,
    }


def pay(ozet, adet):
    """Tüm farklı olaylar içindeki yüzde; olay yoksa tanımsız (None)."""
    return None if ozet["olay_sayisi"] == 0 else 100 * adet / ozet["olay_sayisi"]


# ── Biçim ──────────────────────────────────────────────────────────────────
def ondalik(sayi, basamak):
    return f"{sayi:.{basamak}f}".replace(".", ",")


def yuzde_metni(deger, neden="olay yok"):
    return f"hesaplanamadı ({neden})" if deger is None else f"%{ondalik(deger, 2)}"


def sure_metni(ms, neden):
    if ms is None:
        return f"hesaplanamadı ({neden})"
    return f"{ondalik(ms / 1000, 1)} s ({ondalik(ms / 60000, 2)} dk)"


def zaman_metni(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def rapor_metni(konu, baslangic, bitis, okuma, ozet, gonderilen, makine, olcum_ani):
    o = ozet
    gec, zamaninda, gecikmeler = o["gec"], o["zamaninda"], o["gecikmeler"]
    satir = [f"Akış gecikme dağılımı · konu {konu} · ölçüm {olcum_ani:%Y-%m-%d %H:%M} UTC",
             f"Makine: {makine}", "",
             "── Okunan aralık (ofsetler üretici koşusundan hemen önce ve hemen sonra alındı)"]
    for b in sorted(bitis, key=int):
        satir.append(f"  bölüm {b}: {baslangic[b]:>7} → {bitis[b]:>7}   {bitis[b] - baslangic[b]:>6} kayıt "
                     f"(okunan {okuma['bolum_sayilari'].get(b, 0)})")
    satir.append(f"  toplam: {okuma['okunan_kayit']} kayıt · aralıktan beklenen {okuma['beklenen_kayit']} ✓")
    if o["kafka_ilk"] is None:
        satir.append("  Kafka zamanı: geçerli olay yok")
    else:
        satir.append(f"  Kafka zamanı: {zaman_metni(o['kafka_ilk'])} – {zaman_metni(o['kafka_son'])} UTC "
                     f"({(o['kafka_son'] - o['kafka_ilk']) / 1000:.0f} s)")
    satir.append(f"  timestampType: CreateTime (0) {okuma['zaman_turu'].get(0, 0)} kayıt · "
                 f"LogAppendTime (1) {okuma['zaman_turu'].get(1, 0)} kayıt")
    satir.append(f"  olay_zamani çözülemeyen kayıt: {okuma['cozulemeyen']}")
    satir += ["", "── Tekrar", f"  farklı olay (farklı gövde): {o['olay_sayisi']}"]
    kopya = "" if o["en_cok_kopya"] is None else f", en çok {o['en_cok_kopya']} kopya"
    satir.append(f"  tekrar kaydı, doğrudan sayım (kayıt − farklı olay): {o['tekrar_kaydi']} · "
                 f"{o['tekrarli_olay']} olay birden çok kez yazılmış{kopya}")
    if gonderilen is not None:
        fark = okuma["okunan_kayit"] - gonderilen
        satir.append(f"  üreticinin gönderilen sayısı: {gonderilen} → kayıt − gönderilen = {fark} · "
                     f"doğrudan sayımla {'aynı' if fark == o['tekrar_kaydi'] else 'FARKLI'}")
    satir += ["", f"── Gecikme = kafka_zamani − olay_zamani ({o['olay_sayisi']} farklı olay)"]
    if zamaninda:
        satir.append(f"  zamanında (≤ {GEC_ESIK_MS} ms): {len(zamaninda)} olay · en küçük {zamaninda[0]} ms, "
                     f"en büyük {zamaninda[-1]} ms")
    else:
        satir.append(f"  zamanında (≤ {GEC_ESIK_MS} ms): 0 olay")
    gec_ek = f" · en küçük {ondalik(gec[0] / 1000, 1)} s" if gec else ""
    satir.append(f"  geç (> {GEC_ESIK_MS} ms): {len(gec)} olay · geç oranı "
                 f"{yuzde_metni(pay(o, len(gec)))}{gec_ek}")
    for ad, dizi, neden in (("tüm olaylar", gecikmeler, "olay yok"), ("yalnız geç olaylar", gec, "geç olay yok")):
        satir.append(f"  {ad}:")
        for etiket, oran in (("p50", 0.50), ("p90", 0.90), ("p99", 0.99), ("en büyük", 1.0)):
            satir.append(f"    {etiket:<9}{sure_metni(yuzdelik(dizi, oran), neden)}")
    satir += ["", "── Watermark W için tahmini kayıp (sayıma girmeyen olay ÷ tüm farklı olaylar)"]
    for w in WATERMARK_DK:
        olay_duzeyi, pencere = o["kacan"][w]
        if o["olay_sayisi"] == 0:
            satir.append(f"  W = {w:>2} dk: hesaplanamadı (olay yok)")
        else:
            satir.append(f"  W = {w:>2} dk: bir dakikalık pencere varsayımıyla tahmini kayıp "
                         f"{yuzde_metni(pay(o, pencere))} ({pencere} olay) · "
                         f"gecikme > W: {yuzde_metni(pay(o, olay_duzeyi))} ({olay_duzeyi} olay)")
    satir.append("  Varsayımlar: watermark ≈ kaydın Kafka zamanı − W. Spark watermark'ı batch aralarında ilerletir ve")
    satir.append("  ilk batch'lerde 0'dır; bu yüzden akış işinde gerçekte atılan sayı bu tahminden biraz düşük olabilir.")
    satir.append("  Kesin değer akış işinin kendi sayımıyla ölçülmelidir.")
    return "\n".join(satir) + "\n"


def olcum_satirlari(ozet):
    """(bilesen, ne, sonuc, birim); yalnızca veriden hesaplanabilen değerler."""
    o = ozet
    if o["olay_sayisi"] == 0:
        return []
    satirlar = [("Z8", f"geç olay oranı (kafka_zamani − olay_zamani > {GEC_ESIK_MS // 1000} s)",
                 f"{pay(o, len(o['gec'])):.2f}", "%")]
    for etiket, oran in (("p50", 0.50), ("p90", 0.90), ("p99", 0.99), ("en büyük", 1.0)):
        deger = yuzdelik(o["gec"], oran)
        if deger is not None:
            satirlar.append(("Z8", f"geç olay gecikmesi {etiket}", f"{deger / 1000:.1f}", "s"))
    for w in WATERMARK_DK:
        satirlar.append(("Z8", f"tahmini sayıma girmeyen olay, W={w} dk (1 dk pencere)",
                         f"{pay(o, o['kacan'][w][1]):.2f}", "%"))
    satirlar.append(("Z8", "tekrar kaydı (aynı gövde, doğrudan sayım)", str(o["tekrar_kaydi"]), "kayıt"))
    return satirlar


def csv_ekle(yol, satirlar, makine, tarih, notu):
    """Aynı kim + bilesen + ne + not (konu ve ofset aralığı) zaten varsa satırı eklemez.

    Tarih ve makine kimliğe girmez: aynı aralığın başka gün ya da makinede yeniden ölçülmesi aynı
    veriyi ikinci kez saydırır. Dönüş: (eklenen, atlanan).
    """
    mevcut = set()
    if os.path.exists(yol) and os.path.getsize(yol) > 0:
        with open(yol, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                mevcut.add((r["kim"], r["bilesen"], r["ne"], r["not"]))
    yeni = [s for s in satirlar if ("B", s[0], s[1], notu) not in mevcut]
    if not yeni:
        return 0, len(satirlar)
    bos = not os.path.exists(yol) or os.path.getsize(yol) == 0
    with open(yol, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if bos:
            w.writerow(CSV_BASLIK)
        for bilesen, ne, sonuc, birim in yeni:
            w.writerow(["B", bilesen, ne, 1, sonuc, birim, makine, tarih, notu])
    return len(yeni), len(satirlar) - len(yeni)


# ── Kafka'dan okuma ────────────────────────────────────────────────────────
def oku(konu, baslangic, bitis):
    from pyspark.sql import SparkSession, functions as F

    spark = (SparkSession.builder.appName("akis-gecikme-olcumu")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    # startingOffsets dahil, endingOffsets hariçtir: okunan aralık tam olarak koşu sırasında yazılan kayıtlardır.
    ham = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:29092")
           .option("assign", json.dumps({konu: sorted(int(b) for b in bitis)}))
           .option("startingOffsets", json.dumps({konu: baslangic}))
           .option("endingOffsets", json.dumps({konu: bitis}))
           .load())
    kayitlar = (ham.select("partition", "timestampType",
                           F.col("timestamp").alias("kafka_zamani"),
                           F.col("value").cast("string").alias("govde"))
                .withColumn("olay_zamani", F.to_timestamp(F.get_json_object("govde", "$.olay_zamani")))
                .cache())
    okuma = {
        "beklenen_kayit": sum(bitis[b] - baslangic[b] for b in bitis),
        "okunan_kayit": kayitlar.count(),
        "bolum_sayilari": {str(r["partition"]): r["count"] for r in kayitlar.groupBy("partition").count().collect()},
        "zaman_turu": {r["timestampType"]: r["count"] for r in kayitlar.groupBy("timestampType").count().collect()},
        "cozulemeyen": kayitlar.filter(F.col("olay_zamani").isNull()).count(),
    }
    # Üretici bir olayı tekrar gönderirken aynı baytları ikinci kez yazar: aynı gövde = aynı olay.
    # Dağılım farklı olaylar üzerinden hesaplanır; tekrar kaydının Kafka zamanı ilk gönderimden sonradır.
    olaylar = [(r["kopya"], r["kafka_ms"], r["olay_ms"]) for r in
               kayitlar.filter(F.col("olay_zamani").isNotNull())
               .groupBy("govde")
               .agg(F.count("*").alias("kopya"),
                    F.expr("unix_millis(min(kafka_zamani))").alias("kafka_ms"),
                    F.expr("unix_millis(min(olay_zamani))").alias("olay_ms"))
               .collect()]
    spark.stop()
    return okuma, olaylar


def ofsetler(metin):
    return {bolum.strip(): int(ofset) for bolum, ofset in (p.split(":") for p in metin.split(","))}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--konu", default="sensorler")
    ap.add_argument("--baslangic", required=True, help="koşudan hemen önceki bitiş ofsetleri: bolum:ofset,…")
    ap.add_argument("--bitis", required=True, help="koşudan hemen sonraki bitiş ofsetleri: bolum:ofset,…")
    ap.add_argument("--gonderilen", type=int, default=None,
                    help="üreticinin 'toplam … olay' satırındaki sayı (tekrarlar bu sayıya dahil değildir)")
    ap.add_argument("--makine", required=True,
                    help="ölçümü alan makine: bilgisayar, işlemci, RAM · Docker belleği ve CPU · Spark ayarı")
    ap.add_argument("--rapor", default="/kit/kanit/akis-gecikme-dagilimi.txt")
    ap.add_argument("--csv", default="/kit/kanit/olcum/olcum-B.csv")
    a = ap.parse_args()

    baslangic, bitis = ofsetler(a.baslangic), ofsetler(a.bitis)
    if set(baslangic) != set(bitis):
        raise SystemExit("--baslangic ve --bitis aynı bölümleri içermeli")
    if any(bitis[b] < baslangic[b] for b in bitis):
        raise SystemExit("her bölümde bitiş ofseti başlangıçtan küçük olamaz")

    okuma, olaylar = oku(a.konu, baslangic, bitis)
    if okuma["okunan_kayit"] != okuma["beklenen_kayit"]:
        raise SystemExit(f"ofset aralığında {okuma['beklenen_kayit']} kayıt beklenirken "
                         f"{okuma['okunan_kayit']} okundu")

    ozet = ozetle(olaylar)
    rapor = rapor_metni(a.konu, baslangic, bitis, okuma, ozet, a.gonderilen, a.makine,
                        datetime.datetime.now(datetime.timezone.utc))
    print("\n" + rapor)
    with open(a.rapor, "w", encoding="utf-8") as f:
        f.write(rapor)

    aralik = " ".join(f"{b}:{baslangic[b]}-{bitis[b]}" for b in sorted(bitis, key=int))
    notu = f"{a.konu} ofset {aralik} · {ozet['olay_sayisi']} olay"
    satirlar = olcum_satirlari(ozet)
    eklenen, atlanan = csv_ekle(a.csv, satirlar, a.makine, datetime.date.today().isoformat(), notu)
    print(f"✓ rapor {a.rapor} · {a.csv}: {eklenen} ölçüm eklendi, {atlanan} ölçüm aynı aralık için zaten "
          f"vardı (eklenmedi)" + ("" if satirlar else " · geçerli olay olmadığı için ölçüm satırı yok"))


if __name__ == "__main__":
    main()
