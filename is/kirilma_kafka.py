# -*- coding: utf-8 -*-
"""Kırılma deneyi: akış hattı çalışırken tek Kafka düğümü durdurulur ve 90 s sonra yeniden başlatılır.

Alt komutlar:
  uretici  (araclar)  Kit üreticisini (araclar/uretici.py) kodu değiştirilmeden çalıştırır. Producer'a teslim
                      geri çağrısı eklenir; kuyruğa kabul edilen, başarıyla teslim edilen, geri çağrıda hata
                      bildirilen, kuyruğa alınamayan ve flush sonunda bekleyen kayıtlar ayrı sayılır (tekrar
                      gönderimler dahil). Kit üreticisinin "toplam N olay" satırı yalnız produce() denemelerini
                      sayar ve flush(10) sonunda bekleyen kayıtları yok sayar.
  erisim   (araclar)  Kafka'nın istemci gözünden kapandığı ya da yeniden erişilebilir olduğu (konu meta verisi
                      alınıyor, bütün bölümlerin lideri var) ilk anı yazar.
  denetim  (spark)    Zaman çizelgesi, üretici özeti, checkpoint, Delta günlüğü ve Kafka ofsetlerinden kesinti
                      süreleri, teslim sayaçları ve akışın toparlanmasını çıkarır.

Deney (KOK = s3a://islenmis/akis-deney/kafka-durdurma, boş bir kök; geç veri kapalı):
  1) Uç ofsetler B:  docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
                         --bootstrap-server localhost:9092 --topic sensorler
  2) İş:  docker compose exec spark spark-submit is/akis_iskelet.py --sablon iot --cikti s3 --kok KOK --baslangic B
  3) Üretici:  docker compose exec araclar python is/kirilma_kafka.py uretici --ozet /tmp/uretici-ozet.json -- \
                   --grup B231210058 --sablon iot --hiz 50 --sure 300 --gec-orani 0
  4) Üreticinin 90. saniyesinde:  docker compose stop kafka
       docker compose exec araclar python is/kirilma_kafka.py erisim --bekle kapali
  5) Durdurmadan 90 s sonra:  docker compose start kafka
       docker compose exec araclar python is/kirilma_kafka.py erisim --bekle acik
  6) Üretici bitip özetini yazdıktan sonra bitiş ofsetleri E alınır; iki sorgu da E'ye ulaşınca iş durdurulur.
  7) Zaman çizelgesi, üretici özeti ve işin günlüğü spark kapsayıcısına kopyalanır:
       docker compose exec spark spark-submit is/kirilma_kafka.py denetim --kok KOK --baslangic B --bitis E \
           --zaman-cizelgesi Z --uretici-ozeti U --is-gunlugu G --rapor kanit/kirilma-deneyi-kafka.txt

Zaman çizelgesi: satır başına "ad<TAB>epoch_ms<TAB>açıklama". Denetimin kullandığı adlar: kafka_durdu
(kapsayıcının durduğu an, docker State.FinishedAt), kafka_erisilebilir (erisim --bekle acik), uretici_basladi,
uretici_bitti; ofset satırları "ofset_<etiket>" ve açıklama "0:a,1:b,2:c". İş beklenmedik biçimde çıkarsa
"is_cikti", aynı checkpoint ile elle yeniden başlatılırsa "is_elle_yeniden_baslatildi" satırı bulunur.
"""
import argparse
import datetime
import json
import os
import sys
import time

KIT_URETICI = "/kit/araclar/uretici.py"
BOSLUK_ESIGI_SN = 3.0     # üretici her saniye bir tur olay gönderir; 3 s'den uzun teslim boşluğu kesintidir


def simdi_ms():
    return int(time.time() * 1000)


def iso(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3]


# ── uretici ────────────────────────────────────────────────────────────────
def uretici(a, kit_argumanlari):
    import runpy
    import confluent_kafka

    s = {"kabul": 0, "kabul_tekrar": 0, "alinamayan": {}, "basarili": 0, "teslim_hatasi": {},
         "broker_hatasi": {}, "kuyruk_en_buyuk": 0, "kuyruk_en_buyuk_ms": None,
         "saniye": {}, "basari_ms": [], "gecikme_ms": [], "kit_flush": None}

    def say(sozluk, ad, ms):
        k = sozluk.setdefault(ad, {"adet": 0, "ilk_ms": ms, "son_ms": ms})
        k["adet"] += 1
        k["son_ms"] = ms

    def saniye(ms, alan):
        k = s["saniye"].setdefault(str(ms // 1000), {"kabul": 0, "basarili": 0, "hata": 0})
        k[alan] += 1

    def teslim(hata, mesaj):
        ms = simdi_ms()
        if hata is not None:
            say(s["teslim_hatasi"], hata.name(), ms)
            saniye(ms, "hata")
            return
        s["basarili"] += 1
        s["basari_ms"].append(ms)
        saniye(ms, "basarili")
        tur, olusma = mesaj.timestamp()
        if tur == confluent_kafka.TIMESTAMP_CREATE_TIME:
            s["gecikme_ms"].append(ms - olusma)      # CreateTime: istemcinin produce() anında verdiği zaman

    def broker_hatasi(hata):
        say(s["broker_hatasi"], hata.name(), simdi_ms())

    uretimler = []

    class SayacliUretici(confluent_kafka.Producer):
        def __init__(self, ayarlar):
            super().__init__(dict(ayarlar, on_delivery=teslim, error_cb=broker_hatasi))
            self._son_deger = None
            uretimler.append(self)

        def produce(self, *args, **kw):
            deger = kw.get("value", args[1] if len(args) > 1 else None)
            ms = simdi_ms()
            try:
                super().produce(*args, **kw)
            except BufferError:
                # Kuyruk dolu. Kayıt sayılıp atlanır; kit üreticisi bu hatayı yakalamadığı için yeniden
                # fırlatmak üreticiyi broker geri gelmeden durdururdu.
                say(s["alinamayan"], "BufferError (kuyruk dolu)", ms)
                return
            except confluent_kafka.KafkaException as e:
                say(s["alinamayan"], e.args[0].name(), ms)
                return
            s["kabul"] += 1
            if deger is not None and deger is self._son_deger:     # kit, tekrarı aynı nesneyle ikinci kez gönderir
                s["kabul_tekrar"] += 1
            self._son_deger = deger
            saniye(ms, "kabul")

        def poll(self, *args, **kw):
            sonuc = super().poll(*args, **kw)
            kuyruk = len(self)
            if kuyruk > s["kuyruk_en_buyuk"]:
                s["kuyruk_en_buyuk"], s["kuyruk_en_buyuk_ms"] = kuyruk, simdi_ms()
            return sonuc

        def flush(self, *args, **kw):
            bas = simdi_ms()
            kalan = super().flush(*args, **kw)
            if s["kit_flush"] is None:
                s["kit_flush"] = {"zaman_asimi_sn": args[0] if args else kw.get("timeout"),
                                  "baslangic_ms": bas, "bitis_ms": simdi_ms(), "bekleyen": kalan}
            return kalan

    confluent_kafka.Producer = SayacliUretici        # kit üreticisi Producer'ı akis() içinde buradan alır
    sys.argv = [KIT_URETICI] + kit_argumanlari
    baslangic_ms = simdi_ms()
    runpy.run_path(KIT_URETICI, run_name="__main__")
    bitis_ms = simdi_ms()

    p = uretimler[0]
    sonda_bekleyen = len(p)
    ek = None
    if sonda_bekleyen and a.ek_bekleme > 0:
        # Kitin kısa flush'ından sonra kalan kayıtlar teslim edilebilir miydi? Kit dışı ek bekleme, ayrı yazılır.
        bas = simdi_ms()
        kalan = p.flush(a.ek_bekleme)
        ek = {"zaman_asimi_sn": a.ek_bekleme, "baslangic_ms": bas, "bitis_ms": simdi_ms(), "bekleyen": kalan}

    basari = sorted(s["basari_ms"])
    bosluklar = [{"onceki_basari_ms": x, "sonraki_basari_ms": y, "sure_sn": round((y - x) / 1000, 3)}
                 for x, y in zip(basari, basari[1:]) if (y - x) / 1000 > BOSLUK_ESIGI_SN]
    gecikme = sorted(s["gecikme_ms"])

    def yuzdelik(q):
        return gecikme[min(len(gecikme) - 1, int(q * len(gecikme)))] if gecikme else None

    ozet = {"kit_argumanlari": kit_argumanlari, "baslangic_ms": baslangic_ms, "bitis_ms": bitis_ms,
            "kabul": s["kabul"], "kabul_tekrar": s["kabul_tekrar"], "alinamayan": s["alinamayan"],
            "basarili": s["basarili"], "teslim_hatasi": s["teslim_hatasi"], "broker_hatasi": s["broker_hatasi"],
            "kit_flush": s["kit_flush"], "kit_flush_sonrasi_bekleyen": sonda_bekleyen, "ek_flush": ek,
            "son_bekleyen": len(p), "kuyruk_en_buyuk": s["kuyruk_en_buyuk"],
            "kuyruk_en_buyuk_ms": s["kuyruk_en_buyuk_ms"],
            "ilk_basari_ms": basari[0] if basari else None, "son_basari_ms": basari[-1] if basari else None,
            "bosluklar": bosluklar, "basari_ms": basari,
            "gecikme_ms": {"p50": yuzdelik(0.50), "p99": yuzdelik(0.99), "en_buyuk": gecikme[-1] if gecikme else None},
            "saniye": s["saniye"]}
    with open(a.ozet, "w", encoding="utf-8") as f:
        json.dump(ozet, f, ensure_ascii=False)
    hatalar = sum(v["adet"] for v in s["teslim_hatasi"].values())
    alinamayan = sum(v["adet"] for v in s["alinamayan"].values())
    print(f"teslim sayacı: kabul {s['kabul']} (tekrar {s['kabul_tekrar']}) · başarılı {s['basarili']} · "
          f"teslim hatası {hatalar} · kuyruğa alınamayan {alinamayan} · kit flush sonrası bekleyen "
          f"{sonda_bekleyen} · son bekleyen {len(p)} → {a.ozet}", flush=True)


# ── erisim ─────────────────────────────────────────────────────────────────
def erisim(a):
    from confluent_kafka.admin import AdminClient
    sys.path.insert(0, "/kit/araclar")
    from ortak import KAFKA

    bas, deneme = time.time(), 0
    while time.time() - bas < a.zaman_asimi:
        deneme += 1
        deneme_ms = simdi_ms()
        try:
            # Her denemede yeni istemci: önbellekteki meta veri eski durumu göstermesin.
            md = AdminClient({"bootstrap.servers": KAFKA, "log_level": 0}).list_topics(topic=a.konu, timeout=1)
            konu = md.topics.get(a.konu)
            acik = (konu is not None and konu.error is None and bool(konu.partitions)
                    and all(b.leader >= 0 and b.error is None for b in konu.partitions.values()))
        except Exception:
            acik = False
        if acik == (a.bekle == "acik"):
            ms = deneme_ms if a.bekle == "acik" else simdi_ms()
            print(f"{ms}\t{iso(ms)}\t{deneme}", flush=True)
            return 0
        time.sleep(0.2)
    print(f"ZAMAN_ASIMI\t{a.zaman_asimi}\t{deneme}", flush=True)
    return 1


# ── denetim ────────────────────────────────────────────────────────────────
def zaman_cizelgesi_oku(yol):
    satirlar = []
    with open(yol, encoding="utf-8") as f:
        for s in f:
            parca = s.rstrip("\n").split("\t", 2)
            if len(parca) == 3 and parca[1].isdigit():
                satirlar.append((parca[0], int(parca[1]), parca[2]))
    return satirlar


def gunluk_ozeti(yol):
    """Spark günlüğündeki uyarı ve hata satırları: ilk görüldüğü saat, sayı. Yığın satırları atlanır."""
    import re
    bicim = re.compile(r"^(\d\d:\d\d:\d\d) (WARN|ERROR) (\S+): (.*)$")
    gorulen, geride = {}, 0
    with open(yol, encoding="utf-8", errors="replace") as f:
        for s in f:
            m = bicim.match(s.rstrip())
            if not m:
                continue
            if "falling behind" in m.group(4):
                geride += 1
                continue
            anahtar = (m.group(2), m.group(3), re.sub(r"\d+", "N", m.group(4))[:140])
            k = gorulen.setdefault(anahtar, {"ilk": m.group(1), "son": m.group(1), "adet": 0, "ornek": m.group(4)})
            k["adet"] += 1
            k["son"] = m.group(1)
    return gorulen, geride


def yeniden_hesap(spark, F, Window, kafka, kok, yaz):
    from sorgular import ANOMALI_ESIK, SEMA
    from akis_yeniden_baslatma import TEKRAR_ANAHTARI
    olaylar = (kafka.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                            F.col("timestamp").alias("kafka_zamani"))
               .select("o.*", "kafka_zamani").withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
               .filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())).cache()
    gecerli = olaylar.count()
    tekil = olaylar.dropDuplicates(TEKRAR_ANAHTARI).cache()
    tekil_sayi = tekil.count()
    yaz(f"  geçerli (sensor_id ve olay_zamani dolu) {gecerli} · 6 alana göre tekil {tekil_sayi} "
        f"(ayıklanan {gecerli - tekil_sayi})")

    s3 = spark.read.format("delta").load(f"{kok}/s3_anomali")
    anahtar = ["pencere_baslangic", "sensor_id"]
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
    ayni_batch_cift = s3.groupBy(*anahtar, "batch_id").count().filter("count > 1").count()
    toplam = guncel.agg(F.sum("olay"), F.sum("anomali")).first()
    ref_toplam = ref.agg(F.sum("r_olay"), F.sum("r_anomali")).first()
    yaz(f"  S3 son değer (anahtar başına en büyük batch_id) ↔ yeniden hesap: referans {ref.count()} anahtar · "
        f"çıktıda olmayan {eksik} · referansta olmayan {fazla} · sayımı farklı {farkli} · aynı (pencere, sensör, "
        f"batch_id) birden çok satır {ayni_batch_cift}")
    yaz(f"    Σ olay çıktı {toplam[0]} / referans {ref_toplam[0]} · Σ anomali çıktı {toplam[1]} / referans "
        f"{ref_toplam[1]} (kayan pencere: her olay 10 pencerede sayılır)")

    s4 = spark.read.format("delta").load(f"{kok}/s4_sessizlik")
    s4_son_batch = s4.agg(F.max("batch_id")).first()[0]
    s4_son = s4.filter(F.col("batch_id") == s4_son_batch)
    s4_ref = olaylar.groupBy("sensor_id").agg(F.max("olay_zamani").alias("r_son_olay"),
                                              F.max("kafka_zamani").alias("r_son_kafka"))
    s4_fark = (s4_son.join(s4_ref, "sensor_id", "full")
               .filter(~F.col("son_olay_zamani").eqNullSafe(F.col("r_son_olay")) |
                       ~F.col("son_kafka_zamani").eqNullSafe(F.col("r_son_kafka"))).count())
    yaz(f"  S4 son batch {s4_son_batch}: {s4_son.count()} satır, sessiz {s4_son.filter('sessiz').count()} · "
        f"sensör başına son olay/Kafka zamanı yeniden hesaptan farklı: {s4_fark}")
    return {"eksik": eksik, "fazla": fazla, "farkli": farkli, "s4_fark": s4_fark}


def sorgu_toparlanmasi(ad, d, baslangic, bitis, olay, yaz):
    from akis_yeniden_baslatma import batch_girdileri, ofset_metni
    cp = {int(k): v for k, v in d["checkpoint"].items()}
    txn = {}
    for v in d["delta"].values():
        if v["txn"] is not None:
            txn.setdefault(v["txn"], []).append(v)
    girdi = batch_girdileri(cp, baslangic)
    durdu, erisilebilir = olay["kafka_durdu"], olay["kafka_erisilebilir"]

    yaz(f"── {ad}")
    yaz("  batch · planlama (batchTimestampMs) · offsets/ dosyası · commits/ dosyası · commits/ − planlama · okunan kayıt"
        " · Delta commit · bitiş ofseti")
    for b in sorted(cp):
        v = cp[b]
        sure = ((v["commits_dosya_ms"] - v["batch_zamani_ms"]) / 1000
                if v["commits_dosya_ms"] and v["batch_zamani_ms"] else None)
        dl = txn.get(b, [])
        dl_metin = ",".join(f"s{x['surum']} {iso(x['zaman_ms'])}" for x in dl) if dl else "-"
        yaz(f"  {b:>3} · {iso(v['batch_zamani_ms']) if v['batch_zamani_ms'] else '-'} · "
            f"{iso(v['offsets_dosya_ms']) if v['offsets_dosya_ms'] else '-'} · "
            f"{iso(v['commits_dosya_ms']) if v['commits_dosya_ms'] else 'YOK'} · "
            f"{f'{sure:.1f} s' if sure is not None else '-'} · {girdi[b]} · {dl_metin} · {ofset_metni(v['bitis'])}")

    veri = [b for b in sorted(cp) if girdi[b] > 0 and cp[b]["commits_dosya_ms"]]
    once = [b for b in veri if cp[b]["commits_dosya_ms"] <= durdu]
    sonra = [b for b in veri if cp[b]["commits_dosya_ms"] > durdu]
    son_once, ilk_sonra = (once[-1] if once else None), (sonra[0] if sonra else None)
    kesinti_plan = [b for b in sorted(cp) if cp[b]["batch_zamani_ms"] and durdu <= cp[b]["batch_zamani_ms"] < erisilebilir]
    sonuc = {"son_once": son_once, "ilk_sonra": ilk_sonra}
    if son_once is not None:
        yaz(f"  Kafka durmadan önceki son veri içeren commit: batch {son_once}, commits/ "
            f"{iso(cp[son_once]['commits_dosya_ms'])}")
    yaz(f"  Kafka kapalıyken ({iso(durdu)} – {iso(erisilebilir)}) planlanan batch: "
        f"{', '.join(f'{b} ({girdi[b]} kayıt)' for b in kesinti_plan) or 'yok'}")
    if ilk_sonra is not None:
        v = cp[ilk_sonra]
        sonuc["ilk_sonra_ms"] = v["commits_dosya_ms"]
        yaz(f"  Kafka durduktan sonraki ilk veri içeren commit: batch {ilk_sonra}, planlama "
            f"{iso(v['batch_zamani_ms'])}, commits/ {iso(v['commits_dosya_ms'])}, {girdi[ilk_sonra]} kayıt "
            f"(Kafka erişilebilir olduktan {(v['commits_dosya_ms'] - erisilebilir) / 1000:+.1f} s sonra)")
        if son_once is not None:
            sonuc["akis_kesintisi_sn"] = (v["commits_dosya_ms"] - cp[son_once]["commits_dosya_ms"]) / 1000
    else:
        yaz("  Kafka durduktan sonra veri içeren commit YOK")

    ulasan = [b for b in sorted(cp) if cp[b]["bitis"] == bitis and cp[b]["commits_dosya_ms"]]
    son_batch = max(cp)
    son_esit = cp[son_batch]["bitis"] == bitis
    if ulasan:
        b = ulasan[0]
        sonuc["e_ms"] = cp[b]["commits_dosya_ms"]
        yaz(f"  E'ye ({ofset_metni(bitis)}) ulaşan ilk batch {b}: commits/ {iso(cp[b]['commits_dosya_ms'])} · "
            f"Kafka erişilebilir olduktan {(cp[b]['commits_dosya_ms'] - erisilebilir) / 1000:.1f} s, üretici "
            f"bittikten {(cp[b]['commits_dosya_ms'] - olay['uretici_bitti']) / 1000:+.1f} s sonra")
    yaz(f"  Son batch {son_batch} bitişi bölüm bölüm E'ye eşit: {'evet' if son_esit else 'HAYIR'} · "
        f"E'ye ulaşıp commit'lenen batch: {'var' if ulasan else 'YOK'}")

    ardisik = sorted(cp) == list(range(son_batch + 1))
    gerileme, onceki = [], dict(baslangic)
    for b in sorted(cp):
        for p in sorted(set(onceki) | set(cp[b]["bitis"]), key=int):
            if p not in cp[b]["bitis"] or cp[b]["bitis"][p] < onceki.get(p, 0):
                gerileme.append(f"batch {b} bölüm {p}")
        onceki = cp[b]["bitis"]
    toplam = sum(girdi.values())
    aralik = sum(bitis[p] - baslangic[p] for p in bitis)
    commitsiz = [b for b, v in cp.items() if not v["commits_dosya_ms"]]
    yaz(f"  Ofset zinciri: batch 0…{son_batch} ardışık {'evet' if ardisik else 'HAYIR'} · bölüm ofseti geri giden "
        f"{gerileme or 'yok'} · commits/ dosyası eksik {commitsiz or 'yok'} · okunan toplam {toplam} / aralık {aralik}")
    birden_cok = sorted(b for b, x in txn.items() if len(x) > 1)
    veri_yazilmayan = sorted(b for b in cp if girdi[b] > 0 and b not in txn)
    yaz(f"  Delta: {len(d['delta'])} commit · birden çok commit'te görünen txn (batch_id) {birden_cok or 'yok'} · "
        f"kayıt okuyup Delta'ya yazılmayan batch {veri_yazilmayan or 'yok'}")
    sonuc.update({"e_ulasti": bool(ulasan) and son_esit,
                  "zincir_tamam": ardisik and not gerileme and toplam == aralik and son_esit,
                  "birden_cok": birden_cok, "veri_yazilmayan": veri_yazilmayan})
    return sonuc


def denetim(a):
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from pyspark.sql import SparkSession, Window, functions as F
    from akis_yeniden_baslatma import SORGULAR, WATERMARK_DK, durum_oku, kafka_araligi, ofset_coz, ofset_metni

    spark = (SparkSession.builder.appName("kirilma-kafka").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    baslangic, bitis = ofset_coz(a.baslangic), ofset_coz(a.bitis)
    cizelge = zaman_cizelgesi_oku(a.zaman_cizelgesi)
    olay = {}
    for ad, ms, _ in cizelge:
        olay.setdefault(ad, ms)
    with open(a.uretici_ozeti, encoding="utf-8") as f:
        u = json.load(f)

    cikti = []
    yaz = cikti.append
    yaz(f"Kırılma deneyi · akış hattı çalışırken Kafka durduruldu (docker compose stop kafka, ~90 s) · "
        f"konu {a.konu} · kök {a.kok}")
    yaz(f"İş: is/akis_iskelet.py --cikti s3 (watermark {WATERMARK_DK} dk, tetikleme 10 s, foreachBatch → Delta "
        f"append, txnAppId = tablo yolu, txnVersion = batch_id)")
    yaz(f"Üretici: araclar/uretici.py {' '.join(u['kit_argumanlari'])} · kit kodu değiştirilmeden, "
        f"is/kirilma_kafka.py uretici ile teslim sayacı eklenerek (acks=all, idempotent açık, kit ayarları)")
    yaz("Kafka: tek düğüm (KRaft), sensorler 3 bölüm, çoğaltma 1. Veri kafka-veri biriminde; stop/start diski korur.")
    if a.makine:
        yaz(f"Makine: {a.makine}")
    yaz("Bütün saatler UTC'dir.")
    yaz("")

    yaz("── Zaman çizelgesi (komutlar ve gözlenen anlar)")
    for ad, ms, metin in sorted(cizelge, key=lambda x: x[1]):
        yaz(f"  {iso(ms)}  [{ad}] {metin}")
    yaz("")

    # ── Kesinti süreleri
    durdu, erisilebilir = olay["kafka_durdu"], olay["kafka_erisilebilir"]
    yaz("── Kesinti süreleri (ayrı ayrı)")
    if "kafka_durdurma_komutu" in olay:
        yaz(f"  Kafka durdurma komutu {iso(olay['kafka_durdurma_komutu'])} → kapsayıcı durdu {iso(durdu)} "
            f"(docker State.FinishedAt; {(durdu - olay['kafka_durdurma_komutu']) / 1000:.1f} s)")
    if "kafka_kapali_gozlendi" in olay:
        yaz(f"  İstemci Kafka'ya ulaşamadığını ilk {iso(olay['kafka_kapali_gozlendi'])}'de gözledi (erisim --bekle kapali)")
    if "kafka_baslatma_komutu" in olay:
        yaz(f"  Kafka başlatma komutu {iso(olay['kafka_baslatma_komutu'])} → kapsayıcı başladı "
            f"{iso(olay.get('kafka_basladi', 0))} (docker State.StartedAt) → istemci yeniden erişti {iso(erisilebilir)}")
    yaz(f"  Kafka kesintisi (kapsayıcı durdu → istemci yeniden erişti): {(erisilebilir - durdu) / 1000:.1f} s")
    bosluk = [b for b in u["bosluklar"] if b["onceki_basari_ms"] <= erisilebilir and b["sonraki_basari_ms"] >= durdu]
    ilk_basari = next((m for m in u["basari_ms"] if m >= durdu), None)
    if bosluk:
        b = max(bosluk, key=lambda x: x["sure_sn"])
        yaz(f"  Üretici teslim kesintisi: son başarılı teslim {iso(b['onceki_basari_ms'])} → sonraki ilk başarılı "
            f"teslim {iso(b['sonraki_basari_ms'])} = {b['sure_sn']:.1f} s")
    if ilk_basari is not None:
        yaz(f"  Kafka durduktan sonra üreticinin ilk başarılı teslimi: {iso(ilk_basari)} (istemci yeniden "
            f"eriştikten {(ilk_basari - erisilebilir) / 1000:+.1f} s sonra)")
    else:
        yaz("  Kafka durduktan sonra üreticinin başarılı teslimi YOK")
    yaz("  Akış kesintisi (sorgu başına, son veri içeren commit → Kafka durduktan sonraki ilk veri içeren commit): "
        "aşağıda sorgu bölümlerinde")
    yaz("")

    # ── Üretici
    hata_sayisi = sum(v["adet"] for v in u["teslim_hatasi"].values())
    alinamayan = sum(v["adet"] for v in u["alinamayan"].values())
    kf = u["kit_flush"]
    yaz("── Üretici teslim sayaçları (tekrar gönderimler dahil)")
    yaz(f"  produce() ile kuyruğa kabul edilen: {u['kabul']} (içinde aynı olayın ikinci gönderimi {u['kabul_tekrar']})")
    yaz(f"  kuyruğa alınamayan: {alinamayan} (sarmalayıcı bu kayıtları sayıp atlar, hatayı yeniden fırlatmaz; "
        f"bu koşuda {'devreye girmedi' if not alinamayan else 'DEVREYE GİRDİ'})" + (" · " + ", ".join(
        f"{k} {v['adet']} ({iso(v['ilk_ms'])}–{iso(v['son_ms'])})" for k, v in u["alinamayan"].items())
        if u["alinamayan"] else ""))
    yaz(f"  başarılı teslim: {u['basarili']} (ilk {iso(u['ilk_basari_ms'])}, son {iso(u['son_basari_ms'])})")
    yaz(f"  geri çağrıda bildirilen teslim hatası: {hata_sayisi}" + (" · " + ", ".join(
        f"{k} {v['adet']} ({iso(v['ilk_ms'])}–{iso(v['son_ms'])})" for k, v in u["teslim_hatasi"].items())
        if u["teslim_hatasi"] else ""))
    if kf:
        yaz(f"  kitin flush({kf['zaman_asimi_sn']}) çağrısı {iso(kf['baslangic_ms'])}–{iso(kf['bitis_ms'])}: "
            f"sonunda bekleyen {kf['bekleyen']}")
    if u["ek_flush"]:
        e = u["ek_flush"]
        yaz(f"  kit dışı ek flush({e['zaman_asimi_sn']}) DEVREYE GİRDİ {iso(e['baslangic_ms'])}–{iso(e['bitis_ms'])}: "
            f"sonunda bekleyen {e['bekleyen']}")
    else:
        yaz(f"  kit dışı ek flush: devreye girmedi (kitin flush'ından sonra bekleyen {u['kit_flush_sonrasi_bekleyen']})")
    yaz(f"  başarılı teslim sayısı yalnız kitin kendi akışından (produce + poll + flush(10)) geliyor: "
        f"{'evet' if not alinamayan and not u['ek_flush'] else 'HAYIR'}")
    yaz(f"  koşu sonunda kuyrukta kalan: {u['son_bekleyen']}")
    denge = u["kabul"] - u["basarili"] - hata_sayisi - u["son_bekleyen"]
    yaz(f"  denge: kabul − başarılı − teslim hatası − kalan = {denge}")
    yaz(f"  kuyruk uzunluğu en büyük {u['kuyruk_en_buyuk']} ({iso(u['kuyruk_en_buyuk_ms']) if u['kuyruk_en_buyuk_ms'] else '-'})"
        f" · CreateTime → geri çağrı süresi p50 {u['gecikme_ms']['p50']} ms, p99 {u['gecikme_ms']['p99']} ms, "
        f"en büyük {u['gecikme_ms']['en_buyuk']} ms")
    yaz("  Not: kit üreticisi poll(0)'u saniyede bir çağırır; geri çağrılar orada çalışır. Teslim anları ve "
        "süreleri bu yüzden en çok ~1 s geç kaydedilir.")
    yaz(f"  broker düzeyi hata bildirimleri (error_cb, kayıt başına değil): " + (", ".join(
        f"{k} {v['adet']} ({iso(v['ilk_ms'])}–{iso(v['son_ms'])})" for k, v in u["broker_hatasi"].items())
        if u["broker_hatasi"] else "yok"))
    kesinti_kabul = sum(v["kabul"] for k, v in u["saniye"].items() if durdu <= int(k) * 1000 < erisilebilir)
    yaz(f"  Kafka kapalıyken kuyruğa kabul edilen: {kesinti_kabul}")
    yaz(f"  {BOSLUK_ESIGI_SN:.0f} s'den uzun teslim boşlukları: " + (", ".join(
        f"{iso(b['onceki_basari_ms'])} → {iso(b['sonraki_basari_ms'])} ({b['sure_sn']:.1f} s)" for b in u["bosluklar"])
        or "yok"))
    yaz("")

    # ── Kafka ofsetleri
    ofsetler = [(ad[6:], ms, ofset_coz(m)) for ad, ms, m in cizelge if ad.startswith("ofset_")]
    yaz("── Kafka uç ofsetleri (bölüm bölüm; kafka-get-offsets.sh)")
    onceki = None
    for etiket, ms, o in ofsetler:
        artis = f" · öncekinden artış {sum(o[p] - onceki[p] for p in o)}" if onceki else ""
        yaz(f"  {etiket:<24} {iso(ms)}  {ofset_metni(o)}{artis}")
        onceki = o
    e_eksi_b = sum(bitis[p] - baslangic[p] for p in bitis)
    kafka = kafka_araligi(spark, a.konu, baslangic, bitis).cache()
    okunan = kafka.count()
    govde_tekrar = okunan - kafka.select("value").distinct().count()
    yaz(f"  E − B = {e_eksi_b} · üreticinin başarılı teslimi {u['basarili']} · Kafka'dan B..E doğrudan okunan "
        f"{okunan} (aynı gövdeli tekrar {govde_tekrar})")
    yaz(f"  farklar: (E − B) − başarılı teslim = {e_eksi_b - u['basarili']} · okunan − (E − B) = {okunan - e_eksi_b}"
        f" · aynı gövdeli tekrar − üreticinin ikinci gönderimi = {govde_tekrar - u['kabul_tekrar']}")
    yaz("")

    # ── Akış
    gorulen, geride = gunluk_ozeti(a.is_gunlugu) if a.is_gunlugu else ({}, None)
    yaz("── Akış işi")
    cikis = [(ad, ms, m) for ad, ms, m in cizelge if ad in ("is_cikti", "is_elle_yeniden_baslatildi")]
    yaz("  Elle müdahale: " + ("; ".join(f"{iso(ms)} {m}" for _, ms, m in cikis) if cikis else
                               "yok (iş süreci deneyin sonundaki durdurmaya kadar çıkmadı)"))
    if a.is_gunlugu:
        yaz(f"  İşin günlüğü: 'falling behind' uyarısı {geride} kez · öteki WARN/ERROR satırları (ilk–son saat, sayı):")
        for (duzey, kaynak, _), k in sorted(gorulen.items(), key=lambda x: x[1]["ilk"])[:15]:
            yaz(f"    {k['ilk']}–{k['son']} ×{k['adet']} {duzey} {kaynak}: {k['ornek'][:300]}")
        if not gorulen:
            yaz("    yok")
    yaz("")
    durum = durum_oku(spark, a.kok, a.konu)
    sorgu = {}
    for ad in SORGULAR:
        sorgu[ad] = sorgu_toparlanmasi(ad, durum[ad], baslangic, bitis, olay, yaz)
        yaz("")

    yaz("── Kafka aralığından (B..E) bağımsız yeniden hesap")
    yh = yeniden_hesap(spark, F, Window, kafka, a.kok, yaz)
    yaz("")

    yaz("── Ölçülen özet")
    yaz(f"  Kafka kesintisi {(erisilebilir - durdu) / 1000:.1f} s · üretici: kabul {u['kabul']}, başarılı "
        f"{u['basarili']}, teslim hatası {hata_sayisi}, kuyruğa alınamayan {alinamayan}, kitin flush'ı sonunda "
        f"bekleyen {kf['bekleyen'] if kf else '-'}, koşu sonunda kalan {u['son_bekleyen']}")
    yaz(f"  E − B {e_eksi_b} · başarılı teslim {u['basarili']} · doğrudan okunan {okunan}")
    for ad, s in sorgu.items():
        yaz(f"  {ad}: akış kesintisi {s['akis_kesintisi_sn']:.1f} s" if "akis_kesintisi_sn" in s else
            f"  {ad}: akış kesintisi hesaplanamadı")
        yaz(f"    E'ye ulaştı {'evet' if s['e_ulasti'] else 'HAYIR'} · ofset zinciri "
            f"{'boşluksuz' if s['zincir_tamam'] else 'TUTARSIZ'} · birden çok commit'te batch_id "
            f"{'yok' if not s['birden_cok'] else s['birden_cok']} · kayıt okuyup yazılmayan batch "
            f"{'yok' if not s['veri_yazilmayan'] else s['veri_yazilmayan']}")
    yaz(f"  Yeniden hesap: S3 eksik {yh['eksik']} · fazla {yh['fazla']} · farklı {yh['farkli']} · S4 farkı {yh['s4_fark']}")

    metin = "\n".join(cikti) + "\n"
    print(metin)
    if a.rapor:
        with open(a.rapor, "w", encoding="utf-8") as f:
            f.write(metin)
        print(f"rapor yazıldı: {a.rapor}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    alt = ap.add_subparsers(dest="komut", required=True)
    u = alt.add_parser("uretici", help="kit üreticisini teslim sayacıyla çalıştırır; '--' sonrası kit argümanları")
    u.add_argument("--ozet", required=True, help="sayaçların yazılacağı JSON dosyası")
    u.add_argument("--ek-bekleme", type=float, default=60,
                   help="kitin flush'ından sonra kayıt kalırsa kit dışı ek flush süresi (s); 0 = yok")
    e = alt.add_parser("erisim", help="Kafka'nın kapandığı ya da yeniden erişilebilir olduğu ilk anı yazar")
    e.add_argument("--bekle", required=True, choices=["acik", "kapali"])
    e.add_argument("--konu", default="sensorler")
    e.add_argument("--zaman-asimi", type=float, default=300)
    n = alt.add_parser("denetim", help="kesinti, teslim sayaçları ve akışın toparlanmasını raporlar")
    n.add_argument("--kok", required=True)
    n.add_argument("--konu", default="sensorler")
    n.add_argument("--baslangic", required=True, help="deneyin başlangıç ofsetleri B, ör. 0:100,1:90,2:120")
    n.add_argument("--bitis", required=True, help="üretici bittikten sonra alınan bitiş ofsetleri E (hariç)")
    n.add_argument("--zaman-cizelgesi", required=True)
    n.add_argument("--uretici-ozeti", required=True)
    n.add_argument("--is-gunlugu", help="akış işinin stdout/stderr günlüğü")
    n.add_argument("--makine")
    n.add_argument("--rapor", help="raporun yazılacağı dosya, ör. kanit/kirilma-deneyi-kafka.txt")

    argumanlar = sys.argv[1:]
    kit = []
    if "--" in argumanlar:
        i = argumanlar.index("--")
        argumanlar, kit = argumanlar[:i], argumanlar[i + 1:]
    a = ap.parse_args(argumanlar)
    if a.komut == "uretici":
        uretici(a, kit)
    elif a.komut == "erisim":
        sys.exit(erisim(a))
    else:
        denetim(a)


if __name__ == "__main__":
    main()
