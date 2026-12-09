# İş bölümü ve çalışma düzeni

**Teslim: 11 Aralık 2026 Cuma 23.59.** Rapor ve sunum PDF'i SABIS'e, kod ve `kanit/` bu depoya. Etiket (`git tag teslim`) en geç Cuma 22.00.

## Roller

Herkes her kararı sunumda savunabilmeli (sorular kişiye yöneltilebilir); aşağıdaki birincil sorumluluktur.

| Rol | Kim | Adımlar | Bileşen (puan) | Dosyalar |
|---|---|---|---|---|
| A · Depolama + toplu hat | Sena | 6, 8, 10 | Z2 (5), Z4 (3), Z5 (10), Z7 (5) + kirli veri sayımı, iki grafik | `is/toplu_is.py`, `analiz/`, `rapor/05`, `rapor/07` |
| B · Akış + servis | _?_ | 7, 9, 11, 12 | Z3 (7), Z6 (4), Z8 (10), Z9 (3) | `is/akis_*.py`, `rapor/06`, `rapor/08`, `rapor/09` |
| C · Ölçek, kalite, kırılma, rapor | _?_ | 3, 4, 5, 13–17 | Z1 (3), Z10 derleme, Z11 (20) tablosu, Z0 (8), README sıfırdan deneme | `rapor/01–04`, `rapor/10–13`, `README.md` |

Ortak:
- Herkes kiti kendi bilgisayarında kurar (Adım 2). Aynı grup kodu aynı veriyi üretir, kimse kimseyi beklemez.
- Z0 (mimari) ve Z11 (kırılma) birlikte yazılır. Kırılma deneyleri: A `docker compose stop s3` (toplu iş yazarken), B `docker compose stop kafka` (akış çalışırken), C tepe yük ve geç veri. C tabloyu derler.
- Sıfırdan çalıştırma denemesini (Adım 17) kodu en az yazan üye yapar.

## Takvim

| Gün | A | B | C |
|---|---|---|---|
| Çar 9 Ara | kurulum, depo, Adım 6 (Parquet, kodek, dosya düzeni, kirli veri sayımı) | kurulum, Adım 7 (bölüm anahtarı, sıcak nokta, tekrar) | kurulum, Adım 3–5 (veri sözlüğü, dört kusur, KVKK, ölçek, mimari taslağı) |
| Per 10 Ara | Adım 8 (toplu iş, explain, Spark UI, performans) ve Adım 10 (Delta) | Adım 11 (akış, watermark deneyi, yeniden başlatma), Adım 9, 12 | Z11 tablosu, kırılma deneyi, rapor iskeleti, kirli veri tablosu |
| Cum 11 Ara | öğlene kadar bütün ölçümler `kanit/` içinde; öğleden sonra rapor bölümleri | aynı | rapor birleştirme, Z0 son hâl, sunum PDF, README sıfırdan deneme, 22.00 etiket + SABIS |

## Kurallar

- **Ölçüm yoksa iddia yok.** Her ölçüm kendi dosyana: `kanit/olcum/olcum-<rol>.csv` (sütunlar: kim, bilesen, ne, kac_kez, sonuc, birim, makine, tarih, not). C sonda `kanit/olcumler.csv` olarak birleştirir. Önce/sonra karşılaştırmaları aynı makinede alınır.
- Herkes yalnız kendi dosyalarını değiştirir; ortak dosyada (README, docker-compose.yml) değişiklik önce grupta söylenir.
- Push'tan önce `git pull --rebase`.
- Commit mesajı: `<alan>: <ne>` (ör. `toplu: parquet kodek ölçümü`).
- Ham veri ve büyük dosyalar depoya konmaz.
