# -*- coding: utf-8 -*-
"""Toplu veriyi, üreticinin belirli bir günde çalıştırılmış hâliyle yeniden üretir.

uretici.py --toplu tarih aralığını çalıştırıldığı günden geriye sayar (uretici.toplu: datetime.now);
arıza saati de tarihten türetilir. Rastgelelik tohumu grup kodundan gelir. Bu yüzden aynı üretim günü
verildiğinde aynı satırlar üretilir; değişen yalnız dosya adlarındaki rastgele ektir.

Betik, uretici modülündeki `datetime` adını now() değeri verilen güne düşen bir alt sınıfla değiştirir
ve uretici.toplu()'yu `uretici.py --grup <grup> --sablon iot --toplu <n> --gun <g>` ile aynı ayarlarla
çağırır. Değişiklik yalnız bu modüldeki adı etkiler; S3 istemcisinin imza zamanı gerçek saatte kalır.

Kullanım (araclar kapsayıcısında, repo kökünde):
  python is/toplu_veri_yeniden_uret.py --uretim-gunu 2026-12-09 --kuru   # S3'e yazmaz, sayar
  python is/toplu_veri_yeniden_uret.py --uretim-gunu 2026-12-09          # S3'e yazar

Yazma kuralları:
  - s3://ham/iot/ ya da s3://ham/boyut/iot/ altında tek nesne bile varsa hiçbir şey yazmadan çıkar.
  - uretici.toplu() --ekle kipinde çağrılır; böylece eski dosyaları silen dala girilmez.
  - S3 istemcisi yalnız bu iki öneke put_object'e izin verir; silme çağrısı hata verir.
  - Üretim yarıda kalırsa o ana kadar yazılan nesneler listelenir.
"""
import argparse, collections, contextlib, datetime as dt, hashlib, io, json, os, random, sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "araclar"))
import uretici
from grup import normalle, tohum

KOVA = "ham"
ONEKLER = ("iot/", "boyut/iot/")
ALANLAR = ["sensor_id", "bolge", "sicaklik", "nem", "titresim"]


def sabit_gunlu_datetime(gun):
    class SabitGun(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(gun.year, gun.month, gun.day, 12, 0, tzinfo=tz)
    return SabitGun


def hedefteki_nesneler(istemci):
    nesneler = []
    for onek in ONEKLER:
        for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=KOVA, Prefix=onek):
            nesneler += [o["Key"] for o in sayfa.get("Contents", [])]
    return nesneler


class SinirliIstemci:
    """Gerçek S3 istemcisini sarar: yazmayı iki önekle sınırlar, silmeyi engeller, yazılanları kaydeder."""

    def __init__(self, istemci):
        self._istemci = istemci
        self.yazilan = []

    def get_paginator(self, ad):
        return self._istemci.get_paginator(ad)

    def put_object(self, Bucket, Key, Body):
        if Bucket != KOVA or not Key.startswith(ONEKLER):
            raise PermissionError(f"izin verilmeyen yazma: s3://{Bucket}/{Key}")
        sonuc = self._istemci.put_object(Bucket=Bucket, Key=Key, Body=Body)
        self.yazilan.append(Key)
        return sonuc

    def delete_objects(self, **_):
        raise PermissionError("silme çağrısı engellendi")

    delete_object = delete_objects


class SayanIstemci:
    """Kuru çalıştırma: yazılacak nesneleri özetler, hiçbir yere yazmaz."""

    def __init__(self):
        self.gunluk, self.boyut, self.bos, self.zaman = {}, {}, collections.Counter(), []

    def get_paginator(self, _):
        return type("BosSayfalayici", (), {"paginate": lambda self, **k: []})()

    def put_object(self, Bucket, Key, Body):
        ozet = hashlib.sha256(Body).hexdigest()[:16]
        if "/tarih=" not in Key:
            self.boyut[Key] = ozet
            return
        satirlar = Body.decode("utf-8").rstrip("\n").split("\n")
        for s in satirlar:
            o = json.loads(s)
            self.bos.update(k for k in ALANLAR if o.get(k) is None)
            self.zaman.append(o["olay_zamani"])
        self.gunluk[Key.split("tarih=")[1][:10]] = (len(satirlar), len(satirlar) - len(set(satirlar)), ozet)


def uret(istemci, gun, grup, adet, gun_sayisi):
    uretici.datetime = sabit_gunlu_datetime(gun)
    uretici.s3 = lambda: istemci
    ayar = argparse.Namespace(grup=normalle(grup), sablon="iot", toplu=adet, gun=gun_sayisi, ekle=True,
                              kirli_orani=0.002, tekrar_orani=0.002)       # uretici.py varsayılanları
    rastgele = random.Random(tohum(ayar.grup))
    olay = uretici.uretec(ayar.sablon, rastgele, ayar.grup)
    cikti = io.StringIO()
    with contextlib.redirect_stdout(cikti):
        uretici.toplu(ayar, olay, rastgele)
    return cikti.getvalue().splitlines()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--uretim-gunu", required=True, type=dt.date.fromisoformat,
                    help="üreticinin çalıştırıldığı UTC günü (YYYY-AA-GG)")
    ap.add_argument("--grup", default="B231210058")
    ap.add_argument("--toplu", type=int, default=3_000_000)
    ap.add_argument("--gun", type=int, default=30)
    ap.add_argument("--kuru", action="store_true", help="S3'e yazma; üretilecek veriyi yalnız say")
    a = ap.parse_args(argv)

    gun = a.uretim_gunu
    print(f"üretim günü {gun} (UTC) · tarih aralığı "
          f"{gun - dt.timedelta(days=a.gun)} … {gun - dt.timedelta(days=1)} · {a.toplu:,} olay".replace(",", "."))
    gercek = uretici.s3()
    mevcut = hedefteki_nesneler(gercek)
    print(f"s3://{KOVA}/{ONEKLER[0]} ve s3://{KOVA}/{ONEKLER[1]} altındaki nesne: {len(mevcut)}")
    if mevcut and not a.kuru:
        print("Hedef boş değil; hiçbir şey silinmedi ya da yazılmadı.", *mevcut[:10], sep="\n  ")
        return 1

    istemci = SayanIstemci() if a.kuru else SinirliIstemci(gercek)
    try:
        satirlar = uret(istemci, gun, a.grup, a.toplu, a.gun)
    except BaseException as hata:
        if not a.kuru:
            print(f"Üretim yarıda kaldı ({type(hata).__name__}: {hata}). Yazılan nesne: {len(istemci.yazilan)}",
                  *istemci.yazilan, sep="\n  ")
        raise
    if not a.kuru:
        print(*satirlar, sep="\n")
        print(f"yazılan nesne: {len(istemci.yazilan)}")
        return 0

    g = istemci.gunluk
    print(satirlar[-1])
    for k, ozet in istemci.boyut.items():
        print(f"  {k}  sha256 {ozet}")
    print(f"gün: {len(g)} ({min(g)} … {max(g)}) · gün başı satır: {sorted({v[0] for v in g.values()})}")
    print(f"toplam {sum(v[0] for v in g.values()):,} · birebir tekrar {sum(v[1] for v in g.values()):,}")
    print("boş ya da eksik alan:", ", ".join(f"{k} {istemci.bos[k]:,}" for k in ALANLAR))
    print(f"olay_zamani: {min(istemci.zaman)} … {max(istemci.zaman)}")
    for t in sorted(g):
        print(f"  tarih={t}  satır {g[t][0]:,}  sha256 {g[t][2]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
