# -*- coding: utf-8 -*-
"""Adım 8.6 · iki toplu soruyu cevaplayan iki grafik (Z10).

Toplu işin küçültülmüş çıktısını (analiz/sonuc/*.csv, is/toplu_is.py yazar) okur, PNG çizer.
Kendi bilgisayarınızda çalışır (pandas + matplotlib):
  python analiz/grafikler.py
Çıktı: analiz/grafik-1-bolge-saat.png, analiz/grafik-2-model-anomali.png
"""
from pathlib import Path
import matplotlib
import matplotlib.ticker
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

KOK = Path(__file__).resolve().parent
SONUC = KOK / "sonuc"

# Renkler: dataviz başvuru paleti (kategorik sıra 1–7, açık zemin), doğrulayıcıdan geçti.
# Dört rengin zemin kontrastı < 3:1 → her çizgi doğrudan etiketli, sayılar CSV'de.
KATEGORIK = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2"]
METIN, IKINCIL, IZGARA, EKSEN = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

plt.rcParams.update({
    "font.size": 10, "axes.edgecolor": EKSEN, "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL,
    "ytick.color": IKINCIL, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": IZGARA, "grid.linewidth": 0.6, "axes.axisbelow": True,
})


def grafik1():
    """S1 · bölgelerin günlük sıcaklık deseni (bölge × Türkiye saati, anomaliler hariç)."""
    df = pd.read_csv(SONUC / "s1_bolge_saat.csv")
    sira = df.groupby("bolge")["ort_sicaklik"].mean().sort_values(ascending=False).index.tolist()
    fig, ax = plt.subplots(figsize=(8, 4.6), dpi=200)
    uclar = []
    for i, b in enumerate(sira):
        d = df[df.bolge == b].sort_values("tr_saat")
        ax.plot(d.tr_saat, d.ort_sicaklik, color=KATEGORIK[i], linewidth=2, label=b)
        uclar.append([d.ort_sicaklik.iloc[-1], b, KATEGORIK[i]])
    # Uç etiketleri çakışmasın: en az 1,4 °C aralık
    uclar.sort()
    for j in range(1, len(uclar)):
        uclar[j][0] = max(uclar[j][0], uclar[j - 1][0] + 1.4)
    for y, b, renk in uclar:
        ax.annotate(b, xy=(23.3, y), color=METIN, fontsize=9, va="center")
        ax.plot([23.05, 23.25], [y, y], color=renk, linewidth=2)
    ax.set_xlim(0, 26.5)
    ax.set_xticks(range(0, 24, 3))
    ax.set_xlabel("Türkiye saati")
    ax.set_ylabel("Ortalama sıcaklık (°C)")
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}".replace(".", ",")))
    ax.set_title("Şekil 1 · Bölgelerin günlük sıcaklık deseni (30 gün, anomaliler hariç)",
                 loc="left", fontsize=11, color=METIN)
    ax.legend(loc="upper left", ncol=4, fontsize=8, frameon=False, bbox_to_anchor=(0, -0.14))
    fig.tight_layout()
    fig.savefig(KOK / "grafik-1-bolge-saat.png", bbox_inches="tight")
    plt.close(fig)
    tepe = df.loc[df.groupby("bolge")["ort_sicaklik"].idxmax()]
    dip = df.loc[df.groupby("bolge")["ort_sicaklik"].idxmin()]
    genlik = (tepe.set_index("bolge").ort_sicaklik - dip.set_index("bolge").ort_sicaklik)
    print("Şekil 1: tepe saatleri", dict(zip(tepe.bolge, tepe.tr_saat)),
          "· dip saatleri", dict(zip(dip.bolge, dip.tr_saat)),
          "· gün içi genlik °C", genlik.round(1).to_dict())


def grafik2():
    """S2 · sensör modeline göre anomali oranı (sensör tablosuyla join)."""
    df = pd.read_csv(SONUC / "s2_model_anomali.csv").sort_values("anomali_yuzde")
    fig, ax = plt.subplots(figsize=(8, 3.4), dpi=200)
    ax.barh(df.model, df.anomali_yuzde, color=KATEGORIK[0], height=0.6)
    for y, (v, n, s) in enumerate(zip(df.anomali_yuzde, df.anomali, df.sensor)):
        ax.annotate(f"%{v:.2f}".replace(".", ",") + f"  ({n:,} anomali · {s} sensör)".replace(",", "."),
                    xy=(v, y), xytext=(4, 0), textcoords="offset points", va="center", color=METIN, fontsize=9)
    ax.set_xlim(0, df.anomali_yuzde.max() * 1.55)
    ax.grid(axis="y", visible=False)
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:.2f}".replace(".", ",")))
    ax.set_xlabel("Anomali oranı (%) · titreşim ≥ 1,0")
    ax.set_title("Şekil 2 · Sensör modeline göre anomali oranı (30 gün)", loc="left", fontsize=11, color=METIN)
    fig.tight_layout()
    fig.savefig(KOK / "grafik-2-model-anomali.png", bbox_inches="tight")
    plt.close(fig)
    tx = df.set_index("model").anomali_yuzde
    print(f"Şekil 2: TX-200 %{tx['TX-200']:.2f} · öteki modellerin ortalaması %{tx.drop('TX-200').mean():.2f} "
          f"· oran {tx['TX-200'] / tx.drop('TX-200').mean():.1f} kat")


if __name__ == "__main__":
    grafik1()
    grafik2()
