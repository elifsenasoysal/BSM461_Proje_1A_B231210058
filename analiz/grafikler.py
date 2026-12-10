# -*- coding: utf-8 -*-
"""Adım 8.6 · iki toplu soruyu cevaplayan iki grafik (Z10).

Toplu işin küçültülmüş çıktısını (analiz/sonuc/*.csv, is/toplu_is.py yazar) okur, PNG çizer.
Kendi bilgisayarınızda çalışır (pandas + matplotlib):
  python analiz/grafikler.py
Çıktı: analiz/grafik-1-bolge-saat.png (S1), grafik-2-sensor-anomali.png (S2),
       grafik-3-arizali-gun-saat.png (S2'nin zaman deseni)
"""
from pathlib import Path
import matplotlib
import matplotlib.colors
import matplotlib.ticker
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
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
    ax.set_title("Şekil 10.1 · Bölgelerin günlük sıcaklık deseni (30 gün, anomaliler hariç)",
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
    """S2 · sensör başına anomali oranı, modele göre dağılmış (her nokta bir sensör)."""
    df = pd.read_csv(SONUC / "s2_sensor_anomali.csv")
    df["arizali"] = df.arizali.astype(str).str.lower() == "true"
    modeller = ["TX-200", "SN-10", "KM-5", "TX-100", "SN-12"]
    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=200)
    rng = np.random.default_rng(0)                     # yalnız noktaların yatay dağıtımı için (veri değil)
    for etiket, maske, renk in [("normal sensör", ~df.arizali, KATEGORIK[0]), ("arızalı sensör", df.arizali, KATEGORIK[1])]:
        d = df[maske]
        x = d.model.map({m: i for i, m in enumerate(modeller)}) + rng.uniform(-0.22, 0.22, len(d))
        ax.scatter(x, d.anomali_yuzde, s=22, color=renk, edgecolor="white", linewidth=0.8, label=etiket, zorder=3)
    ax.axhline(1.0, color=IKINCIL, linewidth=1, linestyle=(0, (4, 3)), zorder=2)
    ax.annotate("arızalı sınırı %1,0", xy=(4.45, 1.0), xytext=(0, 4), textcoords="offset points",
                ha="right", color=IKINCIL, fontsize=8)
    tx = df[df.model == "TX-200"]
    ax.annotate(f"10 sensör · %{tx[tx.arizali].anomali_yuzde.min():.2f}–{tx[tx.arizali].anomali_yuzde.max():.2f}".replace(".", ","),
                xy=(0.28, tx[tx.arizali].anomali_yuzde.mean()), color=METIN, fontsize=9, va="center")
    ax.annotate(f"öteki 12 TX-200 · ortalama %{tx[~tx.arizali].anomali_yuzde.mean():.2f}".replace(".", ","),
                xy=(0.28, 0.62), color=METIN, fontsize=9, va="center")
    ax.set_xticks(range(len(modeller)), [f"{m}\n({(df.model == m).sum()} sensör)" for m in modeller])
    ax.grid(axis="x", visible=False)
    ax.set_ylim(0, 2.9)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:.1f}".replace(".", ",")))
    ax.set_ylabel("Anomali oranı (%) · titreşim ≥ 1,0")
    ax.set_title("Şekil 10.2 · Sensör başına anomali oranı, modele göre (30 gün, her nokta bir sensör)",
                 loc="left", fontsize=11, color=METIN)
    ax.legend(loc="upper right", frameon=False, fontsize=8)
    fig.tight_layout()
    fig.savefig(KOK / "grafik-2-sensor-anomali.png", bbox_inches="tight")
    plt.close(fig)
    m = pd.read_csv(SONUC / "s2_model_ayrimi.csv").set_index("model")
    print(f"Şekil 2: arızalı {df.arizali.sum()} sensör %{df[df.arizali].anomali_yuzde.min()}–{df[df.arizali].anomali_yuzde.max()}, "
          f"öteki {(~df.arizali).sum()} sensör %{df[~df.arizali].anomali_yuzde.min()}–{df[~df.arizali].anomali_yuzde.max()} · "
          f"TX-200 hepsi %{m.loc['TX-200','yuzde_hepsi']}, arızalılar hariç %{m.loc['TX-200','yuzde_arizalilar_haric']}")


def grafik3():
    """S2'nin zaman deseni: arızalı sensörlerin anomalileri, gün × saat (UTC)."""
    df = pd.read_csv(SONUC / "s2_arizali_gun_saat.csv")
    tablo = df.pivot_table(index="tarih", columns="utc_saat", values="count", fill_value=0).reindex(columns=range(24), fill_value=0)
    # Sıralı (tek renk, açıktan koyuya) mavi rampa: dataviz başvuru paletinin mavi basamakları
    rampa = matplotlib.colors.LinearSegmentedColormap.from_list(
        "mavi", ["#ffffff", "#cce3fd", "#84b9f3", "#338ced", "#1b64be", "#0e3d7e"])
    fig, ax = plt.subplots(figsize=(8, 6.2), dpi=200)
    im = ax.imshow(tablo.values, aspect="auto", cmap=rampa, vmin=0)
    ax.set_xticks(range(0, 24, 3))
    ax.set_yticks(range(0, len(tablo), 3), [str(g)[5:] for g in tablo.index[::3]])
    ax.grid(False)
    for k in ["left", "bottom"]:
        ax.spines[k].set_visible(False)
    ax.set_xlabel("Saat (UTC; Türkiye saati = UTC + 3)")
    ax.set_ylabel("Gün (ay-gün)")
    cb = fig.colorbar(im, ax=ax, fraction=0.035, pad=0.02)
    cb.set_label("Anomali sayısı (10 arızalı sensör)", color=IKINCIL)
    cb.outline.set_visible(False)
    ax.set_title("Şekil 10.3 · Arızalı sensörlerde anomaliler her gün tek bir saatte toplanıyor",
                 loc="left", fontsize=11, color=METIN)
    fig.tight_layout()
    fig.savefig(KOK / "grafik-3-arizali-gun-saat.png", bbox_inches="tight")
    plt.close(fig)
    pay = (tablo.max(axis=1) / tablo.sum(axis=1))
    print(f"Şekil 3: en yoğun saatin günlük payı ortalama %{100 * pay.mean():.1f} (en düşük %{100 * pay.min():.1f}); "
          f"tepe saat {tablo.idxmax(axis=1).nunique()} farklı saatte")


if __name__ == "__main__":
    grafik1()
    grafik2()
    grafik3()
