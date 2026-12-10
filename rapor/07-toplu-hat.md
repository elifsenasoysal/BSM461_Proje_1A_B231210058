# 7. Toplu hat · Z5

> Sorumlu: A · Önerilen uzunluk: 3 sayfa · Gerekçelerin uzun hâli ve olası sorular: `rapor/kararlar-A.md` (Karar 4–8)

## 7.1 Hattın adımları

Toplu iş `is/toplu_is.py` (sorgular `is/sorgular.py` içinde) 30 günlük ham veriyi tek seferde işliyor:

*Tablo 7.1 · Toplu hattın adımları (`kanit/a8-toplu.txt`)*

| # | Adım | Ne oluyor? | Satır |
|---|---|---|---|
| 1 | Okuma | `s3://ham/iot/` JSON, şema elle verilir (5.1) | 3.000.000 |
| 2 | Tekrar ayıklama | birebir aynı satırların fazlası atılır (`dropDuplicates`) | −6.003 |
| 3 | Karantina | `sensor_id`'si olmayan satırlar ayrı tabloya (`s3://islenmis/iot_karantina/`) | −1.227 |
| 4 | Boyut tablosuyla join | 200 satırlık sensör tablosu: eksik `bolge` sensörün bölgesiyle doldurulur | 1.190 düzeltildi |
| 5 | Türetme | `tarih` (UTC günü), `tr_saat` (Türkiye saati) | |
| 6 | Yazma | Parquet, zstd, `tarih=…/` günde 1 dosya (Bölüm 5). Delta tablosu bu çıktıdan ayrı adımda kurulur (`is/a10_delta.py`, 5.3) | 2.992.770 |
| 7 | Toplulaştırma | iki toplu soru (7.2), sonuçlar CSV ve Parquet | 168 + 200 |

Kirli veri kararlarının gerekçesi (neden atıldı, neden karantina, neden düzeltildi, neden tutuldu) Bölüm 10'da.

## 7.2 İki toplu soru

**S1 · eğilim:** Bölgelerin günlük sıcaklık deseni nasıl? Bölge × Türkiye saati için ortalama sıcaklık
(`s1_bolge_saat`, 7 bölge × 24 saat = 168 satır). Anomaliler (titreşim ≥ 1,0) ortalamaya girmiyor: sıcaklığı
15–40 °C sıçratıyorlar ve günün belli saatlerinde toplanıyorlar, o saatte sahte bir tepe oluştururlardı.

**S2 · sıralama:** Hangi sensörler anomali üretiyor? Sensör başına anomali oranı, sensör tablosuyla join edilerek
modeli ve kurulum yılıyla birlikte (`s2_sensor_anomali`, 200 satır, orandan büyükten küçüğe). Anomali eşiği
veriden seçildi: titreşim değerleri 0–0,5 ve 1,5–4,0 aralığında iki kümeye ayrılıyor, arası boş (`kanit/a8-toplu.txt`).

Bulgular ve grafikleri Bölüm 10'da (Şekil 10.1–10.3).

## 7.3 Map / shuffle / reduce yapısı

Spark işi aşamalara bölüyor. Her aşama sınırında bir **shuffle** (planda `Exchange`) var: veri, bir anahtara göre
makineler arasında yeniden dağıtılıyor. Bizim işte shuffle dört yerde oluyor:

1. **Tekrar ayıklama** (`dropDuplicates`): Aynı satırın iki kopyası farklı dosyalarda, dolayısıyla farklı görevlerde
   olabilir. Kopyaları bulmak için bütün satırların, değerlerinin hash'ine göre aynı yere toplanması gerekiyor.
   Kaçınılmaz, ve hattın en büyük shuffle'ı bu: 3 milyon satırın hepsi taşınıyor.
2. **Günlük dosya için yeniden dağıtma** (`repartition("tarih")`): Her günün satırlarını tek göreve topluyor,
   böylece günde tek dosya yazılıyor (5.2). Bilerek eklediğimiz bir shuffle: küçük dosya problemini çözüyor.
3. **groupBy** (S1, S2): Aynı grubun satırları farklı görevlerde. Doğru toplam için aynı yerde buluşmaları gerekiyor.
   Önce her görev kendi payını ön-topluyor (map tarafında birleştirme, MapReduce'taki combiner), ağdan yalnız ara
   sonuçlar geçiyor.
4. **orderBy**: Sonucu sıralamak için değerler aralıklara bölünüyor.

**Join'de shuffle yok.** Sensör tablosu 200 satır. Bu tablo her göreve kopyalanınca (broadcast join) 3 milyon
satırlık olay tablosu yerinden kıpırdamadan join ediliyor (7.6).

## 7.4 explain() yorumu: S2'nin planı

*Şekil 7.1 · S2'nin fiziksel planı, kısaltılmış; aşağıdan yukarı okunur (tam hâli `kanit/explain-1.txt`)*

```
Sort (24)
+- Exchange (21)            rangepartitioning(anomali_yuzde DESC, 8)
   +- HashAggregate (18)    count(1), sum(titresim >= 1.0)                 ← son sayım
      +- Exchange (15)      hashpartitioning(sensor_id, bolge, model, kurulum_yili, 8)
         +- HashAggregate (14)   partial_count(1), partial_sum(...)         ← ön-sayım
            +- BroadcastHashJoin Inner BuildRight (12)   sensor_id = sensor_id
               :- Filter (3)
               :  +- Scan parquet (1)
               :       PushedFilters: [IsNotNull(titresim), IsNotNull(sensor_id)]
               :       ReadSchema: struct<sensor_id:string,bolge:string,titresim:double>
               +- BroadcastExchange (10)                                    ← 200 satır, 7,8 KB
                  +- InMemoryTableScan (5)   önbellekteki sensör tablosu ← Scan csv (7) sensorler.csv
```

- **Scan parquet (1):** `ReadSchema` yalnız 3 sütun okunduğunu gösteriyor (sütun budama). `PushedFilters` iki
  boşluk filtresinin Parquet okuyucusuna itildiğini gösteriyor: satırlar belleğe gelmeden eleniyor.
- **BroadcastExchange (10) → BroadcastHashJoin (12):** Sensör tablosu iş başında önbelleğe alınıyor
  (`.cache()`, birden çok adımda kullanıldığı için) ve buradan her göreve kopyalanıyor. Olay tablosu
  karıştırılmıyor. Planda bu join için normal bir `Exchange` yok.
- **HashAggregate (14) → Exchange (15):** `groupBy` yüzünden var. Aynı sensörün satırları 8 görevin hepsinde
  bulunabiliyor. Her görev kendi payını sensör başına ön-sayıyor, sonra ara sayılar sensöre göre aynı göreve
  toplanıyor. Ağdan 3 milyon satır değil ~1.600 ara satır geçiyor (8 görev × 200 sensör; plan istatistiği
  `rowCount=1.60E+3`).
- **HashAggregate (18):** son sayım; oran bundan sonra hesaplanıyor.
- **Exchange (21):** `orderBy` yüzünden var: sonuç orana göre sıralanacağı için değerler aralıklara bölünüyor.

Plan `AdaptiveSparkPlan` içinde, yani uyarlamalı yürütme (AQE) açık. Spark çalışırken gerçek ara boyutlara bakıp
küçük shuffle bölümlerini birleştirebiliyor. Planda bunlar `AQEShuffleRead` olarak görünüyor.

## 7.5 Spark UI

*Şekil 7.2 · Spark UI, aşamalar listesi (`kanit/spark-ui-asamalar.png`)*

![Spark UI aşamalar](../kanit/spark-ui-asamalar.png)

*Şekil 7.3 · Spark UI, Stage 95'in görev süresi dağılımı (`kanit/spark-ui-gorev-dagilimi.png`)*

![Spark UI görev dağılımı](../kanit/spark-ui-gorev-dagilimi.png)

Görüntüler S2'nin ilk sürümünün çalıştırmasından alındı. O sürüm soruyu model düzeyinde soruyordu ve
`sensor_id` ile `titresim` sütunlarını okuyordu. Okuma aşamasının yapısı bugünkü S2 ile aynı: aynı tablo, aynı 8
görev, okunan sütunlara yalnız `bolge` ekleniyor. Neden değiştirdiğimiz `kararlar-A.md` Karar 7'de.

- **Stage 95** okuma, filtre ve ön-sayım aşaması: 8 görev, 0,5 s. Girdi **6,5 MiB** (Parquet'in tamamı 33,4 MB;
  sütun budaması). Shuffle'a yalnız **22,6 KiB** yazdı. Sonraki tek görevli Stage 98 bu 22,6 KiB'ı okuyup sayımı
  bitirdi.
- **Görev dağılımı:** Görev süreleri en az 0,3 s, ortanca 0,5 s, en çok 0,5 s. Yedi görev ~399 bin satır, sonuncusu
  199,5 bin satır işledi: veri 8 göreve dengeli bölünmüş. Çarpıklık yok. Bunu veride de ölçtük: en dolu `sensor_id`
  bütün satırların %0,52'si, eşit dağılımda %0,50 olurdu (en büyük ÷ ortalama 1,04, `kanit/a8-toplu.txt`).
  Tuzlama gerekmedi.
- Listede 50 "atlanan" (skipped) aşama var. Aynı shuffle çıktısını kullanan sonraki işler o aşamayı yeniden
  çalıştırmıyor, hazır dosyaları okuyor.

## 7.6 Performans kararı: broadcast join (ölçümlü)

**Karar:** S2'de sensör tablosunu broadcast ediyoruz ve bunu kodda açık bir ipucuyla (`F.broadcast`) istiyoruz.

**Ölçüm** (`is/a8_performans.py`): Aynı sorgu, aynı veri, iki join stratejisi. Sort-merge join'i zorlamak için
ipucunu kaldırıp `spark.sql.autoBroadcastJoinThreshold = -1` verdik. Önce sayılmayan bir ısınma turu, sonra 5 tur
ölçtük. Sıra etkisini dışlamak için her turda iki yöntemin sırasını değiştirdik.

*Tablo 7.2 · S2'nin süresi, iki join stratejisi (`kanit/a8-performans.txt`)*

| | Ortalama | Ortanca | 5 çalıştırma | Join | Exchange |
|---|---|---|---|---|---|
| Önce: sort-merge join | 1,42 s | 1,36 s | 1,63 / 1,62 / 1,36 / 1,21 / 1,29 s | SortMergeJoin | 3 |
| **Sonra: broadcast join** | **0,52 s** | 0,51 s | 0,63 / 0,56 / 0,51 / 0,47 / 0,41 s | BroadcastHashJoin | 2 (+1 BroadcastExchange) |

Sort-merge 2,76 kat uzun ve beş turun her birinde daha yavaş.

**Neden?** Sort-merge planında (`kanit/explain-2-sortmerge.txt`) iki yeni `Exchange` var: biri 3 milyon satırlık
olay tablosunu, öbürü sensör tablosunu `sensor_id`'ye göre karıştırıyor. Buna karşılık `groupBy` Exchange'i
kayboluyor, çünkü veri zaten `sensor_id`'ye göre dağılmış. Net etki: ~1.600 ara satırlık küçük bir shuffle'ın
yerine 3 milyon satırlık büyük bir shuffle.

**Neden açık ipucu?** Spark bu tabloyu kendi eşiğiyle (10 MB) de broadcast ediyordu. İpucu, kararı Spark'ın tablo
boyutu tahminine bırakmamak için: sensör tablosu 100 kat ölçekte bile birkaç MB kalır. Broadcast küçük taraf
büyüdüğünde kötü olur. Tablo her görevin belleğine kopyalandığı için yüzlerce MB'lık bir tablo bellek taşmasına
yol açar; o durumda doğru seçim sort-merge.

**Ölçümün sınırı:** Tek makinede shuffle ağdan geçmiyor, aynı makinede diske yazılıp okunuyor. Gerçek bir kümede
3 milyon satırın ağdan geçmesi daha pahalı olur; sort-merge'ün bedeli ölçtüğümüz 2,76 kattan büyük olur.
