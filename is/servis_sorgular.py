# -*- coding: utf-8 -*-
"""SERVİS SORGULARI — MongoDB'deki akış sonuçları üzerinde erişim desenleri, gecikme ölçümü ve pano çıktısı.

Erişim desenleri (senaryo kartı: servis sorgusu p99 en fazla 50 ms):
  A  tek sensörün güncel durumu            sensor_durum     _id ile nokta okuma
  B  alarmdaki sensörler (sessiz ya da     sensor_durum     {sessiz: 1} ve {son_pencere.esik_asildi: 1}
     son tam pencerede eşik aşıldı)
  C  bir sensörün en yeni 60 penceresi     anomali_pencere  {sensor_id: 1, pencere_baslangic: -1}
     (sensor_id eşitliği, pencere_baslangic azalan, limit 60; zaman aralığı filtresi yok)
Koleksiyonları is/servis_mongo_yukle.py doldurur.

Alt komutlar (araclar kapsayıcısında):
  docker compose exec araclar python is/servis_sorgular.py olc --makine "<bilgisayar · Docker belleği/CPU>"
  docker compose exec araclar python is/servis_sorgular.py pano

olc   Her desen için ısınma çağrılarından sonra N kez çalıştırır; süre istemcide, sorgunun gönderilmesinden
      sonucun tamamının alınmasına kadar ölçülür (ağ gidiş-dönüşü ve BSON çözümü dahil). Tek istemci,
      ardışık çağrı: eş zamanlı yük altındaki gecikmeyi göstermez. Sonuç ekrana ve --kanit dosyasının
      sonuna; özet satırlar kanit/olcum/olcum-B.csv'ye.
pano  sensor_durum'un o anki görüntüsünü, B sorgusunun alarm kümesiyle birlikte CSV'ye yazar.
Bağlantılı hafta: H8 (servis deposu, erişim deseni, indeks)
"""
import argparse
import csv
import datetime
import math
import os
import random
import sys
import time

from pymongo import DESCENDING, MongoClient

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "araclar"))
from ortak import MONGO_ADRES

P99_SINIR_MS = 50
GECMIS_PENCERE = 60                       # 1 dk kaydırmada, pencereler kesintisizse son 1 saat
CSV_BASLIK = ["kim", "bilesen", "ne", "kac_kez", "sonuc", "birim", "makine", "tarih", "not"]


# ── Erişim desenleri ───────────────────────────────────────────────────────
def sensor_durumu(vt, sensor_id):
    return vt.sensor_durum.find_one({"_id": sensor_id})


ALARM_FILTRESI = {"$or": [{"sessiz": True}, {"son_pencere.esik_asildi": True}]}


def alarmdaki_sensorler(vt):
    return list(vt.sensor_durum.find(ALARM_FILTRESI, {"sessiz": 1, "geride_sn": 1, "son_pencere": 1}))


def pencere_gecmisi(vt, sensor_id):
    return list(vt.anomali_pencere.find({"sensor_id": sensor_id})
                .sort("pencere_baslangic", DESCENDING).limit(GECMIS_PENCERE))


def plan_ozeti(vt, desen, sensor_id):
    """explain('executionStats'): kullanılan aşamalar, incelenen anahtar/belge ve dönen belge sayısı."""
    if desen == "A":
        imlec = vt.sensor_durum.find({"_id": sensor_id}).limit(1)
    elif desen == "B":
        imlec = vt.sensor_durum.find(ALARM_FILTRESI)
    else:
        imlec = (vt.anomali_pencere.find({"sensor_id": sensor_id})
                 .sort("pencere_baslangic", DESCENDING).limit(GECMIS_PENCERE))
    plan = imlec.explain()
    istatistik = plan["executionStats"]

    def asamalar(dugum):
        ad = dugum.get("stage", "?")
        if dugum.get("indexName"):
            ad += f"({dugum['indexName']})"
        alt = dugum.get("inputStages") or ([dugum["inputStage"]] if "inputStage" in dugum else [])
        return ad + ("[" + ", ".join(asamalar(d) for d in alt) + "]" if alt else "")

    return (f"{asamalar(plan['queryPlanner']['winningPlan'])} · incelenen anahtar "
            f"{istatistik['totalKeysExamined']} · incelenen belge {istatistik['totalDocsExamined']} · "
            f"dönen {istatistik['nReturned']}")


# ── Ölçüm ──────────────────────────────────────────────────────────────────
def yuzdelik(sirali, oran):
    """En yakın sıra yöntemi."""
    return sirali[max(0, math.ceil(len(sirali) * oran) - 1)]


def olc(vt, a):
    sensorler = sorted(d["_id"] for d in vt.sensor_durum.find({}, {"_id": 1}))
    if not sensorler:
        sys.exit("sensor_durum boş: önce is/servis_mongo_yukle.py çalıştırılmalı")
    ornek = vt.sensor_durum.find_one()
    kaynak = ornek["kaynak"]
    belge = {"anomali_pencere": vt.anomali_pencere.count_documents({}),
             "sensor_durum": vt.sensor_durum.count_documents({})}
    yuklemeler = {k: vt[k].distinct("yukleme_id") for k in belge}
    rastgele = random.Random(a.tohum)
    desenler = {
        "A": ("tek sensörün güncel durumu (_id)", lambda s: sensor_durumu(vt, s)),
        "B": ("alarmdaki sensörler (sessiz ya da eşik aşıldı)", lambda s: alarmdaki_sensorler(vt)),
        "C": (f"bir sensörün son {GECMIS_PENCERE} penceresi", lambda s: pencere_gecmisi(vt, s)),
    }

    satirlar = [f"\nSERVİS SORGU GECİKMESİ · {datetime.datetime.now(datetime.timezone.utc):%Y-%m-%d %H:%M:%S} UTC",
                f"hedef {a.mongo} · veritabanı {a.veritabani} · istemci pymongo, araclar kapsayıcısı · tek istemci, ardışık",
                f"kaynak {kaynak['kok']} · s3 Delta sürümü {kaynak['s3_delta_surumu']} · s4 Delta sürümü "
                f"{kaynak['s4_delta_surumu']} · s4 batch {kaynak['s4_batch_id']}",
                f"belge: anomali_pencere {belge['anomali_pencere']} · sensor_durum {belge['sensor_durum']} · "
                f"yükleme kimliği: {yuklemeler}",
                f"her desen: {a.isinma} ısınma + {a.tekrar} ölçülen çağrı · sensör seçimi rastgele (tohum {a.tohum}) "
                f"· sınır p99 ≤ {P99_SINIR_MS} ms (yalnız bu yerel koşul için)", ""]
    sonuclar = {}
    for desen, (aciklama, cagri) in desenler.items():
        for _ in range(a.isinma):
            cagri(rastgele.choice(sensorler))
        sureler, donen = [], []
        for _ in range(a.tekrar):
            sensor_id = rastgele.choice(sensorler)
            t0 = time.perf_counter_ns()
            sonuc = cagri(sensor_id)
            sureler.append((time.perf_counter_ns() - t0) / 1e6)
            donen.append(0 if sonuc is None else (len(sonuc) if isinstance(sonuc, list) else 1))
        sureler.sort()
        ozet = {"p50": yuzdelik(sureler, 0.50), "p95": yuzdelik(sureler, 0.95),
                "p99": yuzdelik(sureler, 0.99), "en_buyuk": sureler[-1]}
        sonuclar[desen] = (aciklama, ozet, donen)
        satirlar.append(f"{desen}  {aciklama}")
        satirlar.append(f"   p50 {ozet['p50']:.3f} ms · p95 {ozet['p95']:.3f} ms · p99 {ozet['p99']:.3f} ms · "
                        f"en büyük {ozet['en_buyuk']:.3f} ms → p99 {'≤' if ozet['p99'] <= P99_SINIR_MS else '>'} "
                        f"{P99_SINIR_MS} ms")
        satirlar.append(f"   dönen belge/çağrı: en az {min(donen)} · en çok {max(donen)} · toplam {sum(donen)}")
        if desen == "B" and max(donen) == 0:
            satirlar.append("   NOT: alarm listesi bu verilerde boş; ölçüm boş sonuç döndüren sorgunun "
                            "gecikmesidir, dolu bir alarm listesini döndürme performansını kapsamaz.")
        satirlar.append(f"   plan: {plan_ozeti(vt, desen, sensorler[0])}")
    metin = "\n".join(satirlar)
    print(metin)
    if a.kanit:
        with open(a.kanit, "a", encoding="utf-8") as f:
            f.write(metin + "\n")

    if a.csv:
        tarih = datetime.date.today().isoformat()
        notu = (f"MongoDB 7.0 tek düğüm · pymongo araclar kapsayıcısı · tek istemci ardışık · {a.isinma} ısınma · "
                f"kaynak {kaynak['kok'].rsplit('/', 1)[-1]} s3 v{kaynak['s3_delta_surumu']} s4 v"
                f"{kaynak['s4_delta_surumu']} · {belge['anomali_pencere']}/{belge['sensor_durum']} belge · sınır 50 ms")
        with open(a.csv, "a", encoding="utf-8", newline="") as f:
            yazici = csv.writer(f)
            for desen, (aciklama, ozet, donen) in sonuclar.items():
                ek = f" · dönen {min(donen)}–{max(donen)} belge/çağrı"
                for olcu in ("p50", "p99"):
                    yazici.writerow(["B", "Z6", f"servis sorgusu {desen}: {aciklama} {olcu}", a.tekrar,
                                     f"{ozet[olcu]:.3f}", "ms", a.makine, tarih, notu + ek])


# ── Pano çıktısı ───────────────────────────────────────────────────────────
def pano(vt, a):
    alarm = {d["_id"] for d in alarmdaki_sensorler(vt)}
    alanlar = ["sensor_id", "alarm", "sessiz", "geride_sn", "son_olay_zamani", "son_pencere_baslangic",
               "son_pencere_bitis", "olcum", "anomali", "oran", "esik_asildi", "referans_olay_zamani",
               "s4_batch_id", "s3_delta_surumu", "s4_delta_surumu", "yukleme_id"]
    def zaman(t):
        return t.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z" if t else None   # BSON tarihleri UTC'dir

    with open(a.cikti, "w", encoding="utf-8", newline="") as f:
        yazici = csv.writer(f)
        yazici.writerow(alanlar)
        sayi = 0
        for d in vt.sensor_durum.find().sort("_id"):
            p = d.get("son_pencere") or {}
            geride = None if d["geride_sn"] is None else round(d["geride_sn"], 3)
            yazici.writerow([d["_id"], d["_id"] in alarm, d["sessiz"], geride, zaman(d["son_olay_zamani"]),
                             zaman(p.get("pencere_baslangic")), zaman(p.get("pencere_bitis")), p.get("olcum"),
                             p.get("anomali"), p.get("oran"), p.get("esik_asildi"), zaman(d["referans_olay_zamani"]),
                             d["kaynak"]["s4_batch_id"], d["kaynak"]["s3_delta_surumu"],
                             d["kaynak"]["s4_delta_surumu"], d["yukleme_id"]])
            sayi += 1
    print(f"{a.cikti}: {sayi} sensör · alarm {len(alarm)} "
          f"(sessiz {sum(1 for d in vt.sensor_durum.find({'sessiz': True}, {'_id': 1}))}, "
          f"eşik aşıldı {sum(1 for d in vt.sensor_durum.find({'son_pencere.esik_asildi': True}, {'_id': 1}))})")


ap = argparse.ArgumentParser()
ap.add_argument("komut", choices=["olc", "pano"])
ap.add_argument("--mongo", default=MONGO_ADRES)
ap.add_argument("--veritabani", default="servis")
ap.add_argument("--tekrar", type=int, default=2000)
ap.add_argument("--isinma", type=int, default=100)
ap.add_argument("--tohum", type=int, default=461)
ap.add_argument("--makine", default="")
ap.add_argument("--kanit", default="kanit/servis-mongo.txt", help="boş verilirse yazılmaz")
ap.add_argument("--csv", default="kanit/olcum/olcum-B.csv", help="boş verilirse yazılmaz")
ap.add_argument("--cikti", default="analiz/sonuc/servis_sensor_durumu.csv")
a = ap.parse_args()

vt = MongoClient(a.mongo)[a.veritabani]
olc(vt, a) if a.komut == "olc" else pano(vt, a)
