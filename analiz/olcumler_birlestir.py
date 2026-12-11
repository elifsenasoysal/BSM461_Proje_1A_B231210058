# -*- coding: utf-8 -*-
"""Üç üyenin ölçüm dosyalarını (kanit/olcum/olcum-A/B/C.csv) yönergenin istediği tek dosyada birleştirir:
kanit/olcumler.csv. Her çalıştırmada baştan yazılır; kaynak dosyalara dokunmaz.

Birim düzeltmesi: is/a6_olcum.py ve is/a6_duzen.py boyutları 1024 × 1024'e bölüyor ama birimi "MB"
yazıyor. Bu satırların birimi burada "MiB" olarak düzeltilir (değer değişmez). Ders onluk birim
kullanır (1 MB = 10⁶ bayt); C'nin satırları zaten onluk MB'dir.

Çalıştırma (deponun kökünde):
  docker compose exec araclar python analiz/olcumler_birlestir.py
"""
import csv, os, sys

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KAYNAK = [os.path.join(KOK, "kanit", "olcum", f"olcum-{k}.csv") for k in ("A", "B", "C")]
HEDEF = os.path.join(KOK, "kanit", "olcumler.csv")
BASLIK = ["kim", "bilesen", "ne", "kac_kez", "sonuc", "birim", "makine", "tarih", "not"]


def main():
    satirlar, duzeltilen = [], 0
    for yol in KAYNAK:
        if not os.path.exists(yol):
            print(f"uyarı: {yol} yok, atlandı", file=sys.stderr)
            continue
        with open(yol, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if not (r.get("ne") or "").strip():
                    continue
                if r["kim"] == "A" and r["birim"] == "MB":
                    r["birim"] = "MiB"
                    duzeltilen += 1
                satirlar.append({k: r.get(k, "") for k in BASLIK})

    def anahtar(r):
        b = r["bilesen"]
        return (int(b[1:]) if b[1:].isdigit() else 99, r["kim"])

    satirlar.sort(key=anahtar)            # sıralama kararlı: aynı bileşende her üyenin kendi sırası korunur
    with open(HEDEF, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=BASLIK)
        w.writeheader()
        w.writerows(satirlar)
    sayim = {}
    for r in satirlar:
        sayim[r["kim"]] = sayim.get(r["kim"], 0) + 1
    print(f"{HEDEF}: {len(satirlar)} ölçüm · " + " · ".join(f"{k}: {v}" for k, v in sorted(sayim.items()))
          + f" · birimi MB → MiB düzeltilen: {duzeltilen}")


if __name__ == "__main__":
    main()
