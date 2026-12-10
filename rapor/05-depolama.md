# 5. Depolama: biçim, nesne deposu, tablo biçimi · Z2, Z4, Z7

> Sorumlu: A · Önerilen uzunluk: 3 sayfa · Gerekçelerin uzun hâli ve olası sorular: `rapor/kararlar-A.md` (Karar 1–4, 9)

Bütün ölçümler tek makinede alındı: MacBook Air M2 (16 GB), Docker'a 7,75 GB bellek ve 8 CPU, Spark `local[*]`.
Veri: grup B231210058, şablon IoT, 30 günde 3.000.000 olay (`kanit/uretim-toplu.txt`). Veri küçük ve tek makinede
çalışıyoruz. Bu yüzden süre ölçümleri çalıştırmadan çalıştırmaya 2 kata kadar oynayabiliyor. Kararlarımızı önce
sayılabilen büyüklüklere dayandırdık: bayt, dosya sayısı, satır. Süreyi yalnız fark gürültüden açıkça büyükse kullandık.

## 5.1 Dosya biçimi: JSON → Parquet (Z2)

**Ne yaptık?** Üretici ham olayları satır başına bir JSON nesnesi olarak `s3://ham/iot/` altına yazıyor. Toplu iş
bunları okuyup temizliyor ve Parquet olarak yazıyor. Tablo 5.1 iki biçimi aynı veri ve aynı sorgu üzerinde
karşılaştırıyor. Sorgu: titreşimi 1,5'ten büyük ölçümleri bölgeye göre say.

*Tablo 5.1 · JSON ve Parquet: boyut ve aynı sorgunun süresi (`kanit/a6-olcum.txt`)*

| Biçim | Toplam boyut | Dosya | Sorgu süresi, 3 çalıştırma ortalaması |
|---|---|---|---|
| JSON (ham) | 410,7 MB | 30 | 1,78 s (2,66 / 1,43 / 1,27 s) |
| Parquet (snappy, iskeletin çıktısı) | 45,5 MB | 240 | 1,43 s (1,79 / 1,52 / 0,99 s) |

**Neden Parquet?**
- **Boyut 9,0 kat küçük.** Parquet veriyi sütun sütun saklıyor. Aynı sütundaki benzer değerler (ör. 200 farklı
  `sensor_id`) sözlükle kodlanıp sıkıştırılıyor; JSON ise her satırda alan adlarını da tekrar ediyor.
- **Sorgu yalnız gereken sütunları okuyor.** Adım 8'deki S2 planı bunu gösteriyor (`kanit/explain-1.txt`):
  `ReadSchema: struct<sensor_id, bolge, titresim>` (7 sütundan 3'ü) ve
  `PushedFilters: [IsNotNull(titresim), IsNotNull(sensor_id)]` (filtre okuyucuya itildi). Spark UI'da S2'nin
  okuma aşaması 2.992.770 satır için **6,5 MiB** okudu, oysa Parquet'in tamamı 33,4 MB (Şekil 7.2). JSON'da ise
  her satır baştan sona okunup ayrıştırılmak zorunda.
- Süre farkı (1,78 s'ye 1,43 s) çalıştırmalar arasındaki oynamadan küçük. Bu ölçekte süreyi Spark'ın görev başlatma
  maliyeti belirliyor. Parquet'i hız ölçümüne değil boyuta ve okunan bayta dayanarak seçtik.
- **Şemayı elle veriyoruz.** Şema verilmezse Spark bütün JSON'u bir kez fazladan okuyup tipleri tahmin ediyor;
  bu 4,09 s sürdü. Üstelik tahmin edilen tip veriye göre değişebiliyor. Elle verilen şema tipleri sabitliyor.

**Sıkıştırma kodeki: zstd.** Üç kodeki aynı veriyle denedik (Tablo 5.2).

*Tablo 5.2 · Parquet kodekleri (`kanit/a6-olcum.txt`; sorgu: 3 çalıştırma ortalaması)*

| Kodek | Boyut | Yazma süresi | Sorgu süresi |
|---|---|---|---|
| snappy (Spark varsayılanı) | 44,1 MB | 7,57 s | 0,85 s |
| **zstd** | **35,3 MB** | 6,37 s | 0,99 s |
| gzip | 36,4 MB | 5,57 s | 0,63 s |

zstd snappy'den %20 küçük. Okuma süreleri birbirinden ayırt edilemiyor: her kodekin üç çalıştırması 0,53–1,47 s
arasında, aralıklar üst üste biniyor. Veri toplu sorgulanıyor ve 30 gün saklanıyor; bu yüzden en küçük çıktıyı
veren zstd'yi seçtik. gzip boyutta zstd'ye yakın, ama açılması genelde daha yavaş ve bize bir üstünlüğü yok.
zstd'nin bedeli sıkıştırırken daha çok işlemci harcaması. Bu ölçekte bu bedeli ölçemedik.

## 5.2 Nesne deposu ve dosya düzeni (Z4)

**Dizin düzeni.** Kitteki S3 (SeaweedFS) üç kovada:

```
s3://ham/iot/tarih=YYYY-MM-DD/…jsonl          üreticinin yazdığı ham olaylar, günde 1 dosya
s3://ham/boyut/iot/sensorler.csv              boyut tablosu (200 sensör: bölge, model, kurulum yılı)
s3://islenmis/iot/tarih=YYYY-MM-DD/part-….zstd.parquet   temiz veri, günde 1 dosya
s3://islenmis/iot_karantina/                  sensöre bağlanamayan satırlar (Bölüm 10)
s3://islenmis/iot_sonuc/<soru>/               toplu soruların sonuçları
s3://tablolar/iot/                            Delta tablosu (5.3)
```

**Neden tarihe göre bölümleme?** Sorularımız zamana göre süzüyor. Tarih bölümünde bir günü okuyan sorgu yalnız o
klasörü okur. Bir de saklama kuralı var: senaryo kartına göre ham veri 30 gün tutuluyor (`kanit/senaryo.txt`).
Süresi dolan gün tek bir öneki silerek temizleniyor. Sensöre göre bölümlemeyi seçmedik. 200 sensör × 30 gün
6.000 klasör ve sensör başına günde ~5 KB'lık dosyalar demek; küçük dosya problemi çok daha kötü olurdu.

**Gün UTC günü.** Olay zamanları UTC ("…Z") geliyor; UTC'de yaz saati yok ve her bileşende aynı anlama geliyor.
Bunun bedeli var: satırların **%12,5**'i Türkiye gününe göre başka bir tarih klasörüne düşüyor, çünkü Türkiye günü
UTC 21.00'de başlıyor (`kanit/a8-denetim.txt`). Türkiye gününe göre rapor iki klasör okur. Bunu kabul ettik;
saat bazlı sorularda (S1) Türkiye saatine ayrıca çeviriyoruz.

**Küçük dosya problemi.** İskeletin düzeni günde 8, toplam 240 dosya üretiyordu. Dosya başına ortalama 0,19 MB
düşüyordu. Nedeni şu: tekrarları ayıklayan adım veriyi 8 bölüme karıştırıyor ve her bölüm her güne ayrı bir dosya
yazıyor. Yazmadan önce `repartition("tarih")` ekledik; böylece her günün satırları tek bir göreve düşüyor.

*Tablo 5.3 · Dosya düzeni, önce ve sonra (`kanit/a6-duzen.txt`, `kanit/a6-duzen-ters.txt`; süreler 3 çalıştırma ortalaması)*

| | Önce: iskelet (snappy) | Sonra: zstd, günde 1 dosya |
|---|---|---|
| Dosya sayısı | 240 | **30** |
| Ortalama dosya boyutu | 0,19 MB | 1,11 MB |
| Toplam boyut | 45,5 MB | 33,3 MB |
| Klasörü listeleme (ölçüm sırası: önce → sonra) | 108 ms | 30 ms |
| Klasörü listeleme (ters sıra: sonra → önce) | 135 ms | 35 ms |
| Sorgu süresi (önce → sonra / ters sıra) | 1,30 / 0,90 s | 0,35 / 0,72 s |

İlk ölçümde "sonra" düzeni ikinci sırada ölçülmüştü ve ısınmış bir sistemden yararlanmış olabilirdi. Sıra etkisini
dışlamak için ölçümü ters sırayla da aldık. Listeleme iki sırada da ~4 kat kısaldı. Sorgu da iki sırada kısaldı,
ama ne kadar kısaldığı sıraya bağlı; bu yüzden bir hızlanma oranı vermiyoruz.

**Asıl kural dosya boyutu, "günde 1 dosya" değil.** Hedef dosya başına ~128–512 MB. Bu veride bir günlük Parquet
yalnız 1,1 MB olduğu için kural günde tek dosyaya denk geliyor. Senaryo ölçeğinde durum farklı. Olay başına
~143,5 bayt ölçtük (410,7 MiB / 3.000.000). 15.000 olay/s ile bu günde ~186 GB ham JSON eder. JSON/Parquet(zstd)
oranı ~12 olduğuna göre günde ~15 GB Parquet çıkar. Aynı kural orada günde ~60 dosya demek. Parça sayısı veri
boyutundan hesaplanmalı (Bölüm 4).

**Nesne deposunun bedeli.** HDFS yerine nesne deposu kullanmanın iki bedelini ölçtük:
1. *Listeleme:* Nesne deposunda klasör yok, "klasörü listelemek" önek altındaki nesneleri sayfa sayfa istemek
   demek. Süre dosya sayısıyla büyüyor (Tablo 5.3: 240 dosyada 108–135 ms, 30 dosyada 30–35 ms).
2. *Atomik yeniden adlandırma yok:* HDFS'te bir klasör tek işlemde yeniden adlandırılır. S3'te "taşımak", her dosya
   için kopyala + sil demek. Yarıda kalan bir yazma, klasörde yarım bir sonuç bırakabiliyor. Bunu 5.3'te denedik.

## 5.3 Tablo biçimi: Delta Lake (Z7)

**Ne yaptık?** Toplu hattın temiz çıktısı `s3://tablolar/iot` Delta tablosunda. Tabloyu gerçek bir günlük
işletme gibi iki yazmayla kurduk (`is/a10_delta.py`): önce ilk 29 günü yükledik, sonra son günü ekledik. Günlük
toplu iş her gece bir önceki günü tabloya böyle ekler.

*Tablo 5.4 · Delta tablosunun sürümleri, `DESCRIBE HISTORY` çıktısı (`kanit/a10-delta.txt`)*

| Sürüm | İşlem · kip | Eklenen dosya | Yazılan satır | Not |
|---|---|---|---|---|
| 0 | WRITE · Overwrite | 29 | 2.893.016 | ilk yükleme: 29 gün |
| 1 | WRITE · Append | 1 | 99.754 | yeni gün: 2026-12-08 |

**Zaman yolculuğu.** `spark.read.format("delta").option("versionAsOf", 0)` hâlâ 29 günü ve 2.893.016 satırı
veriyor. `versionAsOf 1` 30 günü ve 2.992.770 satırı veriyor. SQL karşılığı `SELECT … VERSION AS OF 0` aynı sonucu
verdi.

**Nasıl çalışıyor?** Tablo klasöründe veri dosyalarının yanında bir `_delta_log/` klasörü var. Her yazma oraya
numaralı tek bir JSON dosyası ekliyor: `…000.json` içinde 29, `…001.json` içinde 1 tane `add` kaydı var. Okuyucu
klasörü listelemiyor; yalnız günlükte kayıtlı dosyaları okuyor. Tablonun sürümü, günlükteki son JSON'un numarası.

**Atomik yazma deneyi.** Toplu işin bütün tabloyu baştan yazan yolunu (ham JSON → temizle → overwrite, 3 milyon
satır) çalıştırdık. Hedefte ilk yeni veri dosyası göründükten sonra işi Ctrl+C'nin gönderdiği sinyalle (SIGINT)
kestik (`is/a10_kesme.sh`). Kesmeyi betik yaptı, böylece kesme anı kayıtlı ve tekrarlanabilir oldu. Aynı deneyi
çıplak Parquet klasörüyle de yaptık (Tablo 5.5).

*Tablo 5.5 · Yarıda kesilen yazmadan sonra okunan veri (kesmeden önce her hedefte 2.992.770 satır, 30 gün)*

| Hedef · kesme anı | Sonra okunan | Kanıt |
|---|---|---|
| Delta · ilk dosyadan 1,3 s sonra | 2.992.770 satır, sürüm 1 · bozulmadı | `kanit/a10-kesme-delta.txt` |
| Delta · ilk dosyadan 3,5 s sonra | 2.992.770 satır, sürüm 1 · bozulmadı | `kanit/a10-kesme-delta-2.txt` |
| Çıplak Parquet · dosyalar geçici klasördeyken | **okunamıyor** (`UNABLE_TO_INFER_SCHEMA`), klasör boş | `kanit/a10-kesme-parquet.txt` |
| Çıplak Parquet · dosyalar son yerine taşınırken | **1.995.099 satır, 20 gün; hata yok** | `kanit/a10-kesme-parquet-commit.txt` |

**Neden böyle?**
- *Delta:* Yeni dosyalar benzersiz adlarla tablo klasörüne yazılıyor. Ama günlüğe yeni bir JSON girmedikçe
  tablonun parçası sayılmıyorlar. İş kesildiğinde o JSON hiç yazılmadı ve tablo 1. sürümde kaldı. Commit, tek
  bir nesnenin yazılmasından ibaret: ya oluyor ya olmuyor. Kesilen işlerin dosyaları klasörde "yetim" kalıyor:
  diskte duruyorlar ama okunmuyorlar. `VACUUM` bunları saklama süresi (varsayılan 7 gün) dolunca siler. Biz
  çalıştırmadık, çünkü VACUUM eski sürümlerin dosyalarını da silip zaman yolculuğunu kısaltır.
- *Çıplak Parquet, overwrite kipi:* Spark dört adımda yazıyor: (1) eski dosyaları siler, (2) yenilerini
  `_temporary/` altına yazar, (3) iş sonunda onları tek tek son yerine taşır, (4) `_SUCCESS` dosyasını yazar.
  2. adımda kesilen işten geriye hiçbir şey kalmadı: eski veri silinmişti, yenisi gelmemişti. 3. adımda kesilen işte
  dosyaların bir kısmı taşınmıştı. Okuyucu `_SUCCESS`'in yokluğuna bakmadan eldekini okudu.

**Tablo biçimi olmasaydı hangi hatayı yaşardık?** Ya veri kaybı ya da **hata vermeyen eksik sonuç**: 30 günün 10'u
yok, ama sorgular çalışıyor ve yanlış cevap veriyor. İkincisi daha tehlikeli, çünkü kimse fark etmez. Toplu
çıktıyı bu yüzden Delta'ya yazıyoruz. Iceberg da aynı garantiyi verirdi; kitte Delta hazır olduğu için Delta'yı
seçtik. Sınırı da var: S3'te Delta varsayılan olarak tek yazıcı varsayıyor. Bizim hatta tabloya yalnız toplu iş
yazıyor; birden çok yazıcı için ayrı bir kilit deposu gerekirdi.
