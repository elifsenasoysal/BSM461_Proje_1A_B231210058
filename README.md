# BSM461_Proje_1A_B231210058

BSM 461 Büyük Veriye Giriş · Dönem Projesi · 2026-2027 Güz

| | |
|---|---|
| Grup kodu | `B231210058` |
| Şube | 1A |
| Şablon | 3 · IoT sensör telemetrisi ve anomali (`--sablon iot`, Kafka konusu `sensorler`) |
| Üyeler | _(doldurulacak)_ |

Kitin kendi belgesi: [KIT-README.md](KIT-README.md). İş bölümü ve çalışma düzeni: [rapor/00-is-bolumu.md](rapor/00-is-bolumu.md).

## Sıfırdan çalıştırma

Gereksinim: Docker Desktop, Docker'a en az 5 GB bellek. Bütün komutlar deponun kök klasöründe çalıştırılır.

```bash
# 1) Ortam
docker compose up -d
./dogrula.sh --tam

# 2) Senaryo kartı
docker compose exec araclar python araclar/senaryo.py --grup B231210058 --sablon iot

# 3) Toplu (geçmiş) veri → s3://ham/iot/tarih=…/ ve boyut tablosu s3://ham/boyut/iot/
docker compose exec araclar python araclar/uretici.py --grup B231210058 --sablon iot --toplu 3000000 --gun 30

# 4) Toplu hat: temizleme, Parquet, iki toplu soru, explain → kanit/a8-toplu.txt, kanit/explain-1.txt, analiz/sonuc/
docker compose exec spark spark-submit is/toplu_is.py --sablon iot

# 5) Adım 6 ölçümleri (biçim, kodek, dosya sayısı, kirli veri, dosya düzeni) → kanit/olcum/olcum-A.csv
docker compose exec spark spark-submit is/a6_olcum.py
docker compose exec spark spark-submit is/a6_duzen.py
docker compose exec spark spark-submit is/a6_duzen.py --ters

# 6) Adım 8: performans kararı (broadcast ↔ sort-merge join) → kanit/a8-performans.txt
docker compose exec spark spark-submit is/a8_performans.py

# 7) Adım 10 · Delta tablosu: iki sürüm + zaman yolculuğu → kanit/a10-delta.txt
docker compose exec spark spark-submit is/a10_delta.py
#    Yarıda kesme deneyi (Ctrl+C ile aynı sinyal) → kanit/a10-kesme-*.txt
bash is/a10_kesme.sh delta 1            # Delta tablosuna yazarken kes
bash is/a10_kesme.sh parquet 1          # çıplak Parquet: dosyalar geçici klasördeyken kes
bash is/a10_kesme.sh parquet 0 son      # çıplak Parquet: dosyalar son yerine taşınırken kes

# 8) Adım 14 · kırılma deneyi: toplu iş yazarken S3 durursa → kanit/kirilma-deneyi-s3-*.txt (her biri ~1–6 dk)
bash is/kirilma_s3.sh 0                 # depo geri gelmiyor
bash is/kirilma_s3.sh 20                # depo 20 s sonra geri geliyor

# 9) Kararların denetimi (tekrar tanımı, değer aralıkları, anomali tanımı, gün sınırı) → kanit/a8-denetim.txt
docker compose exec araclar python analiz/a8_denetim.py

# 10) Grafikler (kendi bilgisayarınızda, pandas + matplotlib) → analiz/grafik-*.png
python analiz/grafikler.py
```

_(Akış hattı, servis deposu ve pano adımları eklendikçe bu bölüm tamamlanacak.)_

Ham veri depoya konmaz: aynı grup koduyla üretici her seferinde aynı veriyi üretir.

## Klasörler

```
is/        Spark işleri (toplu ve akış)
analiz/    Python analiz betikleri ve grafikler
araclar/   kitin araçları (üretici, senaryo, doğrulama)
kanit/     senaryo kartı, ekran görüntüleri, explain çıktıları, ölçümler, kırılma deneyi
rapor/     rapor bölümleri (Bölüm 6 sırasıyla)
```
