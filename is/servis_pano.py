# -*- coding: utf-8 -*-
"""SERVİS PANOSU — MongoDB'deki sensör durumunu tek sayfalık bir HTML panoya (SVG grafikler) yazar.

Gösterdikleri:
  özet        sensör sayısı, alarmdaki, sessiz ve son tam pencerede eşiği aşmış sensör sayısı
  alarm       B sorgusunun döndürdüğü sensörler ve alarm nedeni
  grafik 1-2  200 sensörün son tam penceredeki anomali oranı ve en yeni olaya göre gecikmesi (geride_sn)
  grafik 3    seçilen sensörlerin pencere geçmişi (C sorgusu): alarmdakiler, son tam pencere oranı en yüksek
              --en-yuksek sensör ve --sensor ile verilenler
Veri: yalnız MongoDB (sensor_durum, anomali_pencere). Koleksiyonları is/servis_mongo_yukle.py doldurur.

Yenileme iki ayrı adımdır:
  veri  MongoDB'deki görüntü yalnız is/servis_mongo_yukle.py yeniden çalıştığında değişir (akış işinin Delta
        tablolarının o anki son sürümü). Panoda "veri yüklemesi" olarak yükleme kimliğiyle görünür.
  pano  Her tur MongoDB'yi baştan sorgular ve HTML'i yeniden yazar ("son sorgu"). --yenile N ile N saniyede bir
        çalışır; sayfa tarayıcıda da aynı aralıkla yeniden yüklenir. Yeni yükleme yoksa her tur aynı içeriği üretir:
        "içerik özeti" (son sorgu zamanı ve sorgu süresi dışındaki sayfanın SHA-256'sı) değişmez.

Çalıştırma (araclar kapsayıcısında):
  docker compose exec araclar python is/servis_pano.py                # bir tur
  docker compose exec araclar python is/servis_pano.py --yenile 30    # 30 s'de bir; Ctrl+C ya da --tur ile durur

Alarm bayrakları (sessiz, son_pencere.esik_asildi) MongoDB'den okunur, pano yeniden hesaplamaz. Eşik çizgileri
bayrakları üreten akış işinin sabitlerinden (is/akis_iskelet.py) okunur.
Bağlantılı hafta: H8 (servis deposu)
"""
import argparse
import ast
import csv
import datetime
import hashlib
import html
import math
import os
import sys
import time

from pymongo import MongoClient

BURASI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BURASI)
from servis_sorgular import MONGO_ADRES, alarmdaki_sensorler, pencere_gecmisi

SORGU_ZAMANI_YERI, SURE_YERI = "\x00sorgu-zamani\x00", "\x00sorgu-suresi\x00"
GRAFIK_GENISLIK = 1180
SOL, SAG, UST, ALT = 64, 24, 40, 46          # SVG çizim alanı kenar boşlukları (px)

# Renkler: açık zemin başvuru paleti. Sıradan sensör nötr gri; alarm "kritik" durum rengi (her zaman etiket ve
# metinle birlikte); seçilen diğer sensörler kategorik sırayla, her grafikte aynı sensör aynı renkte.
METIN, IKINCIL, IZGARA, EKSEN, NOTR = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#b3b3b3"
KRITIK = "#dc3c3d"
KATEGORIK = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]


def akis_esikleri():
    """Akış işi pyspark'a bağlı olduğu için içe aktarılmaz; sabitler kaynak dosyadan sözdizimi ağacıyla okunur."""
    istenen = {"S3_EN_AZ_OLCUM", "S3_ESIK_ORAN", "S4_SESSIZ_SN"}
    with open(os.path.join(BURASI, "akis_iskelet.py"), encoding="utf-8") as f:
        agac = ast.parse(f.read())
    esik = {hedef.id: ast.literal_eval(dugum.value) for dugum in agac.body if isinstance(dugum, ast.Assign)
            for hedef in dugum.targets if isinstance(hedef, ast.Name) and hedef.id in istenen}
    if set(esik) != istenen:
        sys.exit(f"is/akis_iskelet.py içinde bulunamayan sabit: {sorted(istenen - set(esik))}")
    return esik


# ── Sorgular ───────────────────────────────────────────────────────────────
def sorgula(vt, a):
    """Bir turun bütün MongoDB okumaları; süre istemcide, sonuç listeye alınana kadar ölçülür."""
    sure = {}
    t0 = time.perf_counter_ns()
    durumlar = list(vt.sensor_durum.find().sort("_id"))
    sure["sensor_durum tam okuma"] = (time.perf_counter_ns() - t0) / 1e6
    t0 = time.perf_counter_ns()
    alarm = alarmdaki_sensorler(vt)
    sure["B alarm"] = (time.perf_counter_ns() - t0) / 1e6
    if not durumlar:
        sys.exit(f"{a.veritabani}.sensor_durum boş: önce is/servis_mongo_yukle.py çalıştırılmalı")

    alarm_kimlik = sorted(d["_id"] for d in alarm)
    oranli = sorted((d for d in durumlar if d["_id"] not in alarm_kimlik and (d.get("son_pencere") or {}).get("oran")),
                    key=lambda d: (-d["son_pencere"]["oran"], d["_id"]))
    secilen = alarm_kimlik + [d["_id"] for d in oranli[:a.en_yuksek]]
    secilen += [s for s in a.sensor if s not in secilen]
    secilen = secilen[:len(alarm_kimlik) + len(KATEGORIK)]
    gecmis = {}
    t0 = time.perf_counter_ns()
    for sensor_id in secilen:
        gecmis[sensor_id] = pencere_gecmisi(vt, sensor_id)
    sure[f"C geçmiş × {len(secilen)}"] = (time.perf_counter_ns() - t0) / 1e6
    return durumlar, alarm_kimlik, secilen, gecmis, sure


# ── Biçim yardımcıları ─────────────────────────────────────────────────────
def sayi(x, basamak=0):
    if x is None:
        return "—"
    metin = f"{x:,.{basamak}f}"
    return metin.replace(",", " ").replace(".", ",").replace(" ", ".")


def yuzde(x, basamak=1):
    return "—" if x is None else "%" + sayi(100 * x, basamak)


def zaman(t, saniye=True):
    return "—" if t is None else t.strftime("%Y-%m-%d %H:%M:%S" if saniye else "%H:%M")


def e(metin):
    return html.escape(str(metin), quote=True)


def eksen_olcegi(en_buyuk):
    """Yuvarlak eksen: 1-2-2,5-5 × 10^k adımıyla en çok 5 aralık; (üst sınır, adım)."""
    ham = en_buyuk / 4
    buyukluk = 10 ** math.floor(math.log10(ham))
    adim = min(m * buyukluk for m in (1, 2, 2.5, 5, 10) if m * buyukluk >= ham)
    return math.ceil(en_buyuk / adim - 1e-9) * adim, adim


def etiket_yerlestir(istekler, satir=16):
    """Etiketleri istenen y'den başlatır; x aralığı önceki bir etiketle kesişip dikeyde çakışırsa onun üstüne alır.
    istekler: {anahtar: (x, istenen_y, genislik)} → {anahtar: y}"""
    yerlesen = {}
    for anahtar, (x, y, genislik) in sorted(istekler.items(), key=lambda k: k[1][0]):
        degisti = True
        while degisti:
            degisti = False
            for diger, (dx, dg) in ((k, (istekler[k][0], istekler[k][2])) for k in yerlesen):
                if x < dx + dg + 6 and dx < x + genislik + 6 and abs(y - yerlesen[diger]) < satir:
                    y, degisti = yerlesen[diger] - satir, True
        yerlesen[anahtar] = y
    return yerlesen


# ── Grafikler (SVG) ────────────────────────────────────────────────────────
def cubuk_grafik(durumlar, deger, baslik_y, esik, esik_metni, eksen_bicimi, ipucu, alarm, secilen, renk_haritasi,
                 y_en_az):
    yukseklik = 300
    cizim_g, cizim_y = GRAFIK_GENISLIK - SOL - SAG, yukseklik - UST - ALT
    degerler = [deger(d) for d in durumlar]
    y_ust, eksen_adimi = eksen_olcegi(max(y_en_az, max((v or 0) for v in degerler) * 1.05))
    adim = cizim_g / len(durumlar)

    def y(v):
        return UST + cizim_y * (1 - v / y_ust)

    p = [f'<svg viewBox="0 0 {GRAFIK_GENISLIK} {yukseklik}" role="img" aria-label="{e(baslik_y)}">']
    for i in range(round(y_ust / eksen_adimi) + 1):
        v = eksen_adimi * i
        p.append(f'<line x1="{SOL}" x2="{GRAFIK_GENISLIK - SAG}" y1="{y(v):.1f}" y2="{y(v):.1f}" '
                 f'stroke="{IZGARA if i else EKSEN}" stroke-width="1"/>')
        p.append(f'<text x="{SOL - 8}" y="{y(v) + 4:.1f}" class="eksen" text-anchor="end">{eksen_bicimi(v)}</text>')
    p.append(f'<text x="{SOL - 52}" y="{UST - 18}" class="eksen">{e(baslik_y)}</text>')
    konumlar = {}
    for i, (d, v) in enumerate(zip(durumlar, degerler)):
        x = SOL + i * adim
        renk = KRITIK if d["_id"] in alarm else renk_haritasi.get(d["_id"], NOTR)
        yuk = 0 if not v else cizim_y * v / y_ust
        p.append(f'<g><title>{e(ipucu(d))}</title><rect x="{x:.1f}" y="{UST - 4}" width="{adim:.2f}" '
                 f'height="{cizim_y + 4}" fill="transparent"/>'
                 f'<rect x="{x + 1:.1f}" y="{UST + cizim_y - yuk:.1f}" width="{max(adim - 2, 1):.2f}" '
                 f'height="{yuk:.1f}" fill="{renk}"/></g>')
        if d["_id"] in alarm or d["_id"] in secilen:
            konumlar[d["_id"]] = (x + adim / 2, v or 0)
    p.append(f'<line x1="{SOL}" x2="{GRAFIK_GENISLIK - SAG}" y1="{y(esik):.1f}" y2="{y(esik):.1f}" '
             f'stroke="{METIN}" stroke-width="1.5" stroke-dasharray="6 4"/>')
    p.append(f'<text x="{GRAFIK_GENISLIK - SAG}" y="{y(esik) - 6:.1f}" class="esik" text-anchor="end">'
             f'{e(esik_metni)}</text>')
    metinler = {k: ("▲ " if k in alarm else "") + f"{k} · {eksen_bicimi(v, kesin=True)}"
                for k, (_, v) in konumlar.items()}
    # Sıfıra yakın çubukta etiket tabandan 24 px yukarıda başlar; genişlik 13 px yazı için kaba tahmindir.
    # Etiket çubuğun sağına yazılır; sağda başka bir etiketli sensörün çubuğu yazıyı kesiyorsa soluna alınır.
    istekler = {}
    for k, (x, v) in konumlar.items():
        ety, genislik = min(y(v) - 6, UST + cizim_y - 24), 7.4 * len(metinler[k])

        def keser(sol_x):
            return any(sol_x - 3 <= dx <= sol_x + genislik + 3 and y(dv) < ety + 3
                       for d, (dx, dv) in konumlar.items() if d != k and dv)
        sol_x = x + 4
        if keser(sol_x) and not keser(x - 4 - genislik) and x - 4 - genislik >= 8:   # eksen yazıları tabandan uzakta
            sol_x = x - 4 - genislik
        istekler[k] = (sol_x, ety, genislik)
    yerler = etiket_yerlestir(istekler)
    yazilar = []                     # yazılar en son: kılavuz çizgileri ve çubuklar etiketin üstünden geçmez
    for sensor_id, (x, v) in konumlar.items():
        ety = max(yerler[sensor_id], UST - 2)
        renk = KRITIK if sensor_id in alarm else renk_haritasi.get(sensor_id, METIN)
        p.append(f'<line x1="{x:.1f}" x2="{x:.1f}" y1="{ety + 3:.1f}" y2="{UST + cizim_y:.1f}" stroke="{renk}" '
                 f'stroke-width="1" stroke-dasharray="2 2"/>')
        yazilar.append(f'<text x="{istekler[sensor_id][0]:.1f}" y="{ety:.1f}" class="etiket">'
                       f'{e(metinler[sensor_id])}</text>')
    p.extend(yazilar)
    p.append(f'<text x="{SOL}" y="{yukseklik - 14}" class="eksen">{e(durumlar[0]["_id"])}</text>')
    p.append(f'<text x="{GRAFIK_GENISLIK - SAG}" y="{yukseklik - 14}" class="eksen" text-anchor="end">'
             f'{e(durumlar[-1]["_id"])}</text>')
    p.append(f'<text x="{SOL + cizim_g / 2}" y="{yukseklik - 14}" class="eksen" text-anchor="middle">'
             f'sensörler, sensor_id sırasıyla ({len(durumlar)} çubuk)</text>')
    p.append("</svg>")
    return "".join(p)


def gecmis_grafigi(gecmis, renk_haritasi, alarm, esik, en_az_olcum):
    yukseklik = 320
    cizim_g, cizim_y = GRAFIK_GENISLIK - SOL - 190, yukseklik - UST - ALT
    noktalar = [b for belgeler in gecmis.values() for b in belgeler]
    if not noktalar:
        return '<p class="bos">Seçilen sensörler için pencere yok.</p>'
    t_en_az = min(b["pencere_baslangic"] for b in noktalar)
    t_en_cok = max(b["pencere_baslangic"] for b in noktalar)
    aralik = max((t_en_cok - t_en_az).total_seconds(), 60)
    y_ust, eksen_adimi = eksen_olcegi(max(esik * 1.6, max((b.get("oran") or 0) for b in noktalar) * 1.05))

    def x(t):
        return SOL + cizim_g * (t - t_en_az).total_seconds() / aralik

    def y(v):
        return UST + cizim_y * (1 - v / y_ust)

    p = [f'<svg viewBox="0 0 {GRAFIK_GENISLIK} {yukseklik}" role="img" aria-label="pencere geçmişi">']
    for i in range(round(y_ust / eksen_adimi) + 1):
        v = eksen_adimi * i
        p.append(f'<line x1="{SOL}" x2="{SOL + cizim_g}" y1="{y(v):.1f}" y2="{y(v):.1f}" '
                 f'stroke="{IZGARA if i else EKSEN}"/>')
        p.append(f'<text x="{SOL - 8}" y="{y(v) + 4:.1f}" class="eksen" text-anchor="end">{yuzde(v, 0)}</text>')
    p.append(f'<text x="{SOL - 52}" y="{UST - 18}" class="eksen">anomali oranı</text>')
    dakika = int(aralik // 60)
    for k in range(0, dakika + 1, max(1, dakika // 8)):
        t = t_en_az + datetime.timedelta(minutes=k)
        p.append(f'<text x="{x(t):.1f}" y="{UST + cizim_y + 18}" class="eksen" text-anchor="middle">'
                 f'{zaman(t, saniye=False)}</text>')
    p.append(f'<text x="{SOL + cizim_g / 2}" y="{yukseklik - 8}" class="eksen" text-anchor="middle">'
             f'pencere başlangıcı (UTC, 10 dk pencere, 1 dk kaydırma)</text>')
    p.append(f'<line x1="{SOL}" x2="{SOL + cizim_g}" y1="{y(esik):.1f}" y2="{y(esik):.1f}" stroke="{METIN}" '
             f'stroke-width="1.5" stroke-dasharray="6 4"/>')
    son_noktalar = {}
    for sensor_id, belgeler in gecmis.items():
        if not belgeler:
            continue
        renk = renk_haritasi[sensor_id]
        sirali = sorted(belgeler, key=lambda b: b["pencere_baslangic"])
        yol = " ".join(f'{"M" if i == 0 else "L"}{x(b["pencere_baslangic"]):.1f},{y(b.get("oran") or 0):.1f}'
                       for i, b in enumerate(sirali))
        p.append(f'<path d="{yol}" fill="none" stroke="{renk}" stroke-width="2"/>')
        for b in sirali:
            p.append(f'<g><title>{e(sensor_id)} · {zaman(b["pencere_baslangic"], False)}–'
                     f'{zaman(b["pencere_bitis"], False)} · oran {yuzde(b.get("oran"))} · ölçüm {b["olcum"]} · '
                     f'anomali {b["anomali"]} · eşik aşıldı {"evet" if b["esik_asildi"] else "hayır"}</title>'
                     f'<circle cx="{x(b["pencere_baslangic"]):.1f}" cy="{y(b.get("oran") or 0):.1f}" r="8" '
                     f'fill="transparent"/><circle cx="{x(b["pencere_baslangic"]):.1f}" '
                     f'cy="{y(b.get("oran") or 0):.1f}" r="3.5" '
                     + (f'fill="{renk}" stroke="#ffffff" stroke-width="1"/></g>' if b["olcum"] >= en_az_olcum
                        else f'fill="#ffffff" stroke="{renk}" stroke-width="1.5"/></g>'))
        son_noktalar[sensor_id] = y(sirali[-1].get("oran") or 0)
    # Satır sonu etiketleri: en az 17 px aralıkla dizilir; alt kenarı aşan dizi yukarı kaydırılır.
    sirali_son = sorted(son_noktalar.items(), key=lambda k: k[1])
    konum = []
    for _, ety in sirali_son:
        konum.append(max(ety, konum[-1] + 17) if konum else ety)
    tasma = (konum[-1] - (UST + cizim_y)) if konum else 0
    for i in range(len(konum) - 1, -1, -1):
        if tasma <= 0:
            break
        konum[i] -= tasma
        tasma = konum[i - 1] - (konum[i] - 17) if i else 0
    for (sensor_id, _), ety in zip(sirali_son, konum):
        isaret = "▲ " if sensor_id in alarm else ""
        p.append(f'<rect x="{SOL + cizim_g + 28}" y="{ety - 5:.1f}" width="10" height="10" rx="2" '
                 f'fill="{renk_haritasi[sensor_id]}"/>')
        p.append(f'<text x="{SOL + cizim_g + 44}" y="{ety + 4:.1f}" class="etiket">{isaret}{e(sensor_id)}</text>')
    p.append(f'<text x="{SOL + cizim_g - 4}" y="{y(esik) - 6:.1f}" class="esik" text-anchor="end">'
             f'eşik {yuzde(esik, 0)}</text>')
    p.append("</svg>")
    return "".join(p)


# ── Sayfa ──────────────────────────────────────────────────────────────────
def sayfa(vt_adi, durumlar, alarm, secilen, gecmis, esik, yenile):
    sessiz = [d for d in durumlar if d["sessiz"]]
    esik_asan = [d for d in durumlar if (d.get("son_pencere") or {}).get("esik_asildi")]
    yuklemeler = sorted({d["yukleme_id"] for d in durumlar})
    kaynak = durumlar[0]["kaynak"]
    referans = max(d["referans_olay_zamani"] for d in durumlar if d.get("referans_olay_zamani"))
    renk_haritasi = {s: KRITIK for s in alarm}
    renk_haritasi.update({s: KATEGORIK[i] for i, s in enumerate(s for s in secilen if s not in alarm)})
    oran_esik, sessiz_sn, en_az_olcum = esik["S3_ESIK_ORAN"], esik["S4_SESSIZ_SN"], esik["S3_EN_AZ_OLCUM"]
    durum_sozluk = {d["_id"]: d for d in durumlar}

    def oran_bicimi(v, kesin=False):
        return yuzde(v, 1 if kesin else 0)

    def sn_bicimi(v, kesin=False):
        return sayi(v, 1 if kesin else 0) + " s"

    satirlar = []
    for sensor_id in alarm:
        d = durum_sozluk[sensor_id]
        p = d.get("son_pencere") or {}
        neden = []
        if d["sessiz"]:
            neden.append(f"sessiz (geride &gt; {sessiz_sn} s)" if d["son_olay_zamani"] else "hiç olay yok")
        if p.get("esik_asildi"):
            neden.append(f"eşik aşıldı (oran ≥ {yuzde(oran_esik, 0)})")
        satirlar.append(
            f'<tr><td><span class="isaret">▲</span> {e(sensor_id)}</td><td>{" · ".join(neden)}</td>'
            f'<td class="sag">{sayi(d["geride_sn"], 1)}</td><td>{zaman(d["son_olay_zamani"])}</td>'
            f'<td>{zaman(p.get("pencere_baslangic"), False)}–{zaman(p.get("pencere_bitis"), False)}</td>'
            f'<td class="sag">{sayi(p.get("olcum"))}</td><td class="sag">{sayi(p.get("anomali"))}</td>'
            f'<td class="sag">{yuzde(p.get("oran"))}</td></tr>')
    alarm_tablosu = ("<table><thead><tr><th>Sensör</th><th>Alarm nedeni</th><th class='sag'>Geride (s)</th>"
                     "<th>Son olay (UTC)</th><th>Son tam pencere</th><th class='sag'>Ölçüm</th>"
                     "<th class='sag'>Anomali</th><th class='sag'>Oran</th></tr></thead><tbody>"
                     + "".join(satirlar) + "</tbody></table>") if satirlar else \
        '<p class="bos">Alarmdaki sensör yok.</p>'

    def ipucu_oran(d):
        p = d.get("son_pencere") or {}
        return (f'{d["_id"]} · son tam pencere {zaman(p.get("pencere_baslangic"), False)}–'
                f'{zaman(p.get("pencere_bitis"), False)} · oran {yuzde(p.get("oran"))} · ölçüm {p.get("olcum")} · '
                f'anomali {p.get("anomali")}')

    def ipucu_geride(d):
        return f'{d["_id"]} · geride {sayi(d["geride_sn"], 1)} s · son olay {zaman(d["son_olay_zamani"])} UTC'

    grafik_oran = cubuk_grafik(
        durumlar, lambda d: (d.get("son_pencere") or {}).get("oran"), "anomali oranı", oran_esik,
        f"eşik {yuzde(oran_esik, 0)} (ölçüm ≥ {en_az_olcum} iken)", oran_bicimi, ipucu_oran, alarm, secilen,
        renk_haritasi, oran_esik * 1.6)
    grafik_geride = cubuk_grafik(
        durumlar, lambda d: d["geride_sn"], "geride (s)", sessiz_sn, f"sessizlik sınırı {sessiz_sn} s",
        sn_bicimi, ipucu_geride, alarm, secilen, renk_haritasi, sessiz_sn * 1.6)
    grafik_gecmis = gecmis_grafigi(gecmis, renk_haritasi, alarm, oran_esik, en_az_olcum)
    yenileme = f'<meta http-equiv="refresh" content="{yenile}">' if yenile else ""
    sorgu_notu = (f"her {yenile} s'de MongoDB yeniden sorgulanır, sayfa yeniden yüklenir" if yenile
                  else "tek seferlik sorgu; yenilemek için betik yeniden çalıştırılır")
    secilen_metni = ", ".join(secilen) if secilen else "—"

    return f"""<!DOCTYPE html>
<html lang="tr"><head><meta charset="utf-8">{yenileme}
<title>IoT sensör durumu · servis panosu</title>
<style>
 body {{ margin: 0; background: #f6f6f6; color: {METIN}; font: 15px/1.45 "Segoe UI", system-ui, sans-serif; }}
 main {{ width: {GRAFIK_GENISLIK + 40}px; margin: 0 auto; padding: 20px 0 28px; }}
 h1 {{ font-size: 24px; margin: 0 0 2px; }} h2 {{ font-size: 17px; margin: 0 0 4px; }}
 .alt {{ color: {IKINCIL}; }} .kucuk {{ font-size: 13px; }}
 .kart {{ background: #fff; border: 1px solid #e3e3e3; border-radius: 8px; padding: 14px 20px; margin-top: 14px; }}
 .zamanlar {{ display: grid; grid-template-columns: 1fr 1.6fr; gap: 14px; }}
 .zamanlar .kart {{ margin-top: 14px; }}
 .buyuk {{ font-size: 21px; font-weight: 600; font-variant-numeric: tabular-nums; }}
 .ozet {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; }}
 .ozet .kart {{ margin-top: 14px; }} .ozet .deger {{ font-size: 34px; font-weight: 650; line-height: 1.1; }}
 .alarmda .deger {{ color: {METIN}; }} .alarmda {{ border-left: 5px solid {KRITIK}; }}
 table {{ border-collapse: collapse; width: 100%; margin-top: 6px; font-variant-numeric: tabular-nums; }}
 th, td {{ text-align: left; padding: 7px 10px; border-bottom: 1px solid #ececec; }}
 th {{ font-size: 13px; color: {IKINCIL}; font-weight: 600; }} .sag {{ text-align: right; }}
 .isaret {{ color: {KRITIK}; }} .bos {{ color: {IKINCIL}; margin: 6px 0; }}
 svg {{ display: block; width: 100%; height: auto; margin-top: 4px; }}
 svg text {{ font-family: "Segoe UI", system-ui, sans-serif; }}
 svg .eksen {{ font-size: 12px; fill: {IKINCIL}; }} svg .etiket {{ font-size: 13px; fill: {METIN}; font-weight: 600;
   paint-order: stroke; stroke: #ffffff; stroke-width: 4px; stroke-linejoin: round; }}
 svg .esik {{ font-size: 12px; fill: {METIN}; }}
 .lejant span {{ display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin: 0 5px 0 14px; }}
 .lejant span:first-child {{ margin-left: 0; }}
</style></head>
<body><main>
<h1>IoT sensör durumu · servis panosu</h1>
<div class="alt">MongoDB <b>{e(vt_adi)}</b> veritabanı · <code>sensor_durum</code> ve <code>anomali_pencere</code>
 koleksiyonları · bütün zamanlar UTC</div>

<div class="zamanlar">
 <div class="kart"><div class="alt kucuk">Son sorgu (pano)</div>
  <div class="buyuk">{SORGU_ZAMANI_YERI}</div>
  <div class="alt kucuk">{sorgu_notu} · bu turdaki MongoDB sorguları {SURE_YERI}</div></div>
 <div class="kart"><div class="alt kucuk">Veri yüklemesi (MongoDB'deki görüntü)</div>
  <div class="buyuk">{e(", ".join(yuklemeler))}</div>
  <div class="alt kucuk">yalnız <code>is/servis_mongo_yukle.py</code> yeniden çalışınca değişir · kaynak
  <code>{e(kaynak["kok"])}</code> · s3_anomali v{kaynak["s3_delta_surumu"]} · s4_sessizlik
  v{kaynak["s4_delta_surumu"]} (batch {kaynak["s4_batch_id"]}) · referans olay zamanı {zaman(referans)}</div></div>
</div>

<div class="ozet">
 <div class="kart"><div class="alt">Sensör</div><div class="deger">{len(durumlar)}</div>
  <div class="alt kucuk">sensor_durum belgesi</div></div>
 <div class="kart alarmda"><div class="alt"><span class="isaret">▲</span> Alarmda</div>
  <div class="deger">{len(alarm)}</div><div class="alt kucuk">sessiz ya da eşik aşıldı (B sorgusu)</div></div>
 <div class="kart"><div class="alt">Sessiz</div><div class="deger">{len(sessiz)}</div>
  <div class="alt kucuk">son olay, en yeni olayın {sessiz_sn} s'den fazla gerisinde</div></div>
 <div class="kart"><div class="alt">Son tam pencerede eşik aşıldı</div><div class="deger">{len(esik_asan)}</div>
  <div class="alt kucuk">oran ≥ {yuzde(oran_esik, 0)} ve ölçüm ≥ {en_az_olcum}</div></div>
</div>

<div class="kart"><h2>Alarmdaki sensörler</h2>{alarm_tablosu}</div>

<div class="kart"><h2>Son tam penceredeki anomali oranı · {len(durumlar)} sensör</h2>
 <div class="alt kucuk lejant"><span style="background:{KRITIK}"></span>▲ alarmda
  <span style="background:{KATEGORIK[0]}"></span><span style="background:{KATEGORIK[1]};margin-left:2px"></span><span
  style="background:{KATEGORIK[2]};margin-left:2px"></span>oranı en yüksek alarm dışı sensörler (renk, geçmiş
  grafiğindeki çizgiyle aynı)<span style="background:{NOTR}"></span>diğer sensörler · alarm bayrağı MongoDB'den, eşik
  çizgisi akış işinin sabitinden (is/akis_iskelet.py)</div>
 {grafik_oran}</div>

<div class="kart"><h2>En yeni olaya göre sensör gecikmesi (s)</h2>
 <div class="alt kucuk">bütün sensörlerin en yeni olay zamanına ({zaman(referans)}) göre</div>
 {grafik_geride}</div>

<div class="kart"><h2>Pencere geçmişi (C sorgusu: sensör başına en yeni 60 pencere)</h2>
 <div class="alt kucuk">seçilen sensörler: {e(secilen_metni)} · alarmdakiler ve son tam pencere oranı en yüksek
  olanlar · içi boş nokta: ölçüm &lt; {en_az_olcum}, akış işi bu pencerede eşiği değerlendirmez (genellikle
  koşunun başındaki ve sonundaki kısmi pencereler)</div>
 {grafik_gecmis}</div>
</main></body></html>
"""


# ── Ana döngü ──────────────────────────────────────────────────────────────
def tur(vt, a, esik, sira):
    sorgu_zamani = datetime.datetime.now(datetime.timezone.utc)
    durumlar, alarm, secilen, gecmis, sure = sorgula(vt, a)
    sablon = sayfa(a.veritabani, durumlar, alarm, secilen, gecmis, esik, a.yenile)
    ozet = hashlib.sha256(sablon.encode("utf-8")).hexdigest()[:16]
    toplam = sum(sure.values())
    metin = (sablon.replace(SORGU_ZAMANI_YERI, f"{sorgu_zamani:%Y-%m-%d %H:%M:%S} UTC")
             .replace(SURE_YERI, sayi(toplam, 1) + " ms"))
    gecici = a.cikti + ".yaziliyor"
    with open(gecici, "w", encoding="utf-8", newline="\n") as f:
        f.write(metin)
    os.replace(gecici, a.cikti)      # tarayıcı yarım yazılmış dosyayı görmez

    sessiz = sum(1 for d in durumlar if d["sessiz"])
    esik_asan = sum(1 for d in durumlar if (d.get("son_pencere") or {}).get("esik_asildi"))
    yukleme = ", ".join(sorted({d["yukleme_id"] for d in durumlar}))
    print(f"tur {sira} · son sorgu {sorgu_zamani:%Y-%m-%d %H:%M:%S} UTC · veri yüklemesi {yukleme} · "
          f"sensör {len(durumlar)} · alarm {len(alarm)} (sessiz {sessiz}, eşik aşıldı {esik_asan}) {alarm} · "
          f"seçilen {secilen} · MongoDB sorguları {toplam:.1f} ms ("
          + ", ".join(f"{k} {v:.1f}" for k, v in sure.items()) + f") · içerik özeti {ozet} · {a.cikti}",
          flush=True)
    if a.csv:
        with open(a.csv, "a", encoding="utf-8", newline="") as f:
            csv.writer(f).writerow([
                "B", "Z9", "pano turu: tek turdaki MongoDB sorgularının toplam süresi "
                f"(sensor_durum tam okuma + B + C × {len(secilen)})", 1, f"{toplam:.1f}", "ms", a.makine,
                datetime.date.today().isoformat(),
                f"tek tur, istemci süresi, HTML yazımı hariç · Z6 p99 gecikme ölçümü değildir · " +
                " · ".join(f"{k} {v:.1f} ms" for k, v in sure.items()) +
                f" · veritabanı {a.veritabani} · yükleme {yukleme} · {len(durumlar)} sensör · "
                f"{sum(len(g) for g in gecmis.values())} pencere belgesi"])


ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default=MONGO_ADRES)
ap.add_argument("--veritabani", default="servis")
ap.add_argument("--cikti", default="analiz/servis-pano.html")
ap.add_argument("--yenile", type=int, default=0, help="saniye; 0 = tek tur")
ap.add_argument("--tur", type=int, default=0, help="--yenile ile en çok bu kadar tur; 0 = durdurulana kadar")
ap.add_argument("--en-yuksek", type=int, default=3, help="geçmişi çizilecek, oranı en yüksek alarm dışı sensör")
ap.add_argument("--sensor", action="append", default=[], help="geçmişi ayrıca çizilecek sensör (tekrarlanabilir)")
ap.add_argument("--csv", default="", help="tur süresinin ekleneceği ölçüm dosyası; boşsa yazılmaz")
ap.add_argument("--makine", default="")
a = ap.parse_args()

esik = akis_esikleri()
print("akış işindeki eşikler (is/akis_iskelet.py): "
      + " · ".join(f"{k} = {v}" for k, v in sorted(esik.items())), flush=True)
vt = MongoClient(a.mongo)[a.veritabani]
sira = 1
try:
    while True:
        tur(vt, a, esik, sira)
        if not a.yenile or (a.tur and sira >= a.tur):
            break
        sira += 1
        time.sleep(a.yenile)
except KeyboardInterrupt:
    pass
