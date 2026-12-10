# Rol A kararları · depolama ve toplu hat (Z2, Z4, Z5, Z7, Z10)

Her karar aynı düzende: **ne · neden · neyi seçmedik · hoca sorarsa.** Her sayının yanında geldiği kanıt dosyası
yazılı; raporda kanıtı olmayan sayı kullanılmaz. Ölçümlerin hepsi tek makinede alındı: MacBook Air M2, 16 GB,
Docker'a 7,75 GB / 8 CPU, Spark `local[*]`, sürücü 1 GB. Veri: grup B231210058, şablon iot, 3.000.000 satır, 30 gün.

**Ölçümlerin genel sınırı.** Veri 410 MB ve her şey tek makinede. Süre ölçümlerinde Spark'ın açılış ve
planlama maliyeti büyük pay alıyor, aynı ölçüm çalıştırmadan çalıştırmaya 2 kata kadar oynayabiliyor
(`kanit/a6-olcum.txt`). Bu yüzden kararları önce **sayılabilen** büyüklüklere (bayt, dosya sayısı, satır,
Exchange sayısı) dayandırdık; süreyi yalnız fark gürültüden açıkça büyükse ve sıra etkisi denetlendiyse kullandık.

---

## Karar 1 · Toplu veri: 3 milyon olay, 30 gün, bir kez üretildi

**Ne?** `uretici.py --grup B231210058 --sablon iot --toplu 3000000 --gun 30` → 30 günlük dosya × 100.000 olay,
içinde 6.003 tekrar (`kanit/uretim-toplu.txt`).

**Neden?**
- Yönerge "toplu hatta en az birkaç milyon olay" öneriyor.
- Senaryo kartında ham veri 30 gün saklanıyor (`kanit/senaryo.txt`): toplu veri de 30 gün olunca ölçek hesabı
  (Z1) ile birebir örtüşüyor.
- Üretici tarihleri çalıştırıldığı günden geriye sayıyor ve arıza saatini tarihe bağlı seçiyor
  (`araclar/uretici.py`, `_gun_tohumu`). Aynı kod **aynı gün** aynı veriyi üretir. Önce/sonra ölçümleri aynı
  veriyle alınsın diye veri bir kez üretildi, sonra hiç yeniden üretilmedi.

**Hoca sorarsa:** *"Neden 7 gün (varsayılan) değil?"* Kartın saklama süresi 30 gün; günlük desenin her gün
tekrar ettiğini ve arıza saatinin günden güne değiştiğini görmek için de birden çok gün gerekiyor (Karar 7).

---

## Karar 2 · Dosya biçimi Parquet, kodek zstd (Z2)

**Ne?** Ham JSON → Parquet, sıkıştırma zstd (`is/toplu_is.py`, `spark.sql.parquet.compression.codec`).

**Neden?** (`kanit/a6-olcum.txt`, `kanit/olcum/olcum-A.csv`)

| | Boyut | Not |
|---|---|---|
| Ham JSON | 410,7 MB | 30 dosya |
| Parquet snappy | 44,1 MB | |
| **Parquet zstd** | **35,3 MB** | snappy'den %20 küçük |
| Parquet gzip | 36,4 MB | |

- JSON → Parquet: **9 kat** küçülme (iskeletin snappy çıktısıyla 410,7 / 45,5).
- Asıl kazanç okumada: Spark UI'da S2'nin ilk sürümü (yalnız `sensor_id` ve `titresim` sütunları) 2.992.770
  satırı okurken **6,5 MiB** okudu (`kanit/spark-ui-gorev-dagilimi.png`, Stage 95), oysa Parquet'in tamamı 33,4 MB. Parquet sütun sütun saklandığı için
  yalnız sorgunun istediği sütunlar okunuyor. Plan da bunu söylüyor: `ReadSchema: struct<sensor_id, bolge,
  titresim>` (7 sütundan 3'ü) ve `PushedFilters: [IsNotNull(titresim), IsNotNull(sensor_id)]`
  (`kanit/explain-1.txt`). JSON'da her satırın tamamı okunup ayrıştırılmak zorunda.
- Aynı sorgu: JSON 1,78 s · Parquet 1,43 s (3'er çalıştırma). Fark küçük ve çalıştırmalar 1,0–2,7 s arasında
  oynuyor; bu ölçekte süreyi Spark'ın açılış maliyeti belirliyor. Hızı değil boyutu ve okunan baytı gerekçe yaptık.
- Kodeklerin okuma süreleri (0,63–0,99 s) birbirinden ayırt edilemedi; seçim boyuta dayanıyor.

**Neyi seçmedik?**
- *snappy:* Spark'ın varsayılanı, sıkıştırması en hızlı. Okuma gecikmesinin çok önemli olduğu "sıcak" veride
  mantıklı. Bizim veri toplu sorgulanıyor ve 30 gün saklanıyor; %20 daha az depolama ağır basıyor.
- *gzip:* zstd'ye yakın boyut, ama gzip'in açılması genelde daha yavaş; avantajı yok.

**Hoca sorarsa:**
- *"zstd'nin bedeli ne?"* Sıkıştırırken ve açarken daha çok işlemci harcar. Bu ölçekte süre farkını ölçemedik;
  bunu açıkça yazıyoruz. Gerçek ölçekte (Karar 3'teki hesap) %20 depolama farkı günde birkaç GB eder.
- *"Pushdown çalışıyor mu?"* Evet: `PushedFilters` ve `ReadSchema` satırları (`kanit/explain-1.txt`).
- *"Şemayı neden elle verdiniz?"* Şema çıkarımı bütün JSON'u bir kez fazladan okuyor: 4,09 s
  (`kanit/a6-olcum.txt`). Ayrıca çıkarım veriye göre tip değiştirebilir; elle şema tipleri sabitler.

---

## Karar 3 · Dosya düzeni: tarih=…/ (UTC günü), günde tek dosya (Z4)

**Ne?** `s3a://islenmis/iot/tarih=YYYY-MM-DD/` bölümleri; yazmadan önce `repartition("tarih")` → her gün tek dosya.

**Neden?** İskeletin düzeni küçük dosya problemi üretiyordu (`kanit/a6-duzen.txt`, `kanit/a6-duzen-ters.txt`):

| | İskelet (önce) | Bizim düzen (sonra) |
|---|---|---|
| Dosya sayısı | 240 (günde 8) | **30** (günde 1) |
| Ortalama dosya | 0,19 MB | 1,11 MB |
| Klasörü listeleme | 108 ms / 135 ms | **30 ms / 35 ms** |
| Sorgu | 1,30 s / 0,90 s | 0,35 s / 0,72 s |

(İki değer = iki ölçüm sırası. Sıra etkisini dışlamak için ölçüm bir kez de ters sırayla alındı.)
- Günde 8 dosyanın nedeni: tekrarları ayıklayan `dropDuplicates` veriyi 8 bölüme karıştırıyor (shuffle), her
  bölüm her güne bir dosya yazıyordu.
- Listeleme ~4 kat kısa ve bu sonuç iki sırada da aynı. Nesne deposunda klasör diye bir şey yok: "listeleme"
  önek altındaki her nesne için sayfalanmış istekler demek, dosya sayısıyla büyüyor.
- Sorgu süresi iki sırada da kısaldı, ama ne kadar kısaldığı sıraya bağlı (ısınma etkisi). Bunu kesin bir
  hızlanma oranı diye yazmıyoruz.
- Tarihe göre bölümleme, çünkü sorular zamana göre süzülüyor ve 30 günlük saklama süresi dolan günü tek bir
  önek silerek temizlemek mümkün oluyor.

**Asıl kural dosya boyutudur, "günde 1 dosya" değil.** Hedef, dosya başına ~128–512 MB. Bu veride bir gün
yalnız 1,1 MB olduğu için kural günde 1 dosyaya denk geliyor. Gerçek ölçekte hesap (C'nin Z1 hesabıyla
karşılaştırılmalı): 15.000 olay/s × 86.400 s × olay başına ~143 bayt (410,7 MiB / 3 M satır) ≈ **186 GB ham
JSON/gün**; JSON / zstd-Parquet oranı 410,7 / 33,3 ≈ 12 → **~15 GB Parquet/gün** → 256 MB hedefle
günde ~60 dosya. Yani gerçek sistemde `repartition("tarih")` değil, boyuta göre parçalama
(`maxRecordsPerFile` ya da gün başına hesaplanan parça sayısı) gerekir.

**Tarih klasörü neden UTC günü?** Zaman damgaları UTC ("…Z") geliyor; UTC'de yaz saati yok ve her sistemde
tek anlamlı. Bedeli: satırların **%12,5'i** Türkiye gününe göre başka bir klasörde (Türkiye günü UTC
21.00'de başlıyor; 24 saatin 3'ü) (`kanit/a8-denetim.txt`). "Türkiye günü" raporu iki klasör okur; bunu
kabul ettik. Saat bazlı sorularda (S1) Türkiye saatine ayrıca çeviriyoruz.

**Hoca sorarsa:**
- *"HDFS yerine nesne deposunun bedeli?"* Listeleme (yukarıdaki ölçüm) ve atomik yeniden adlandırma olmaması:
  yarıda kalan bir Parquet yazması klasörde yarım dosyalar bırakabilir. Bunu Delta tablosuyla çözüyoruz
  (Adım 10, Z7).
- *"Neden sensöre göre bölümlemediniz?"* 200 sensör × 30 gün = 6.000 klasör ve sensör başına günde ~5 KB'lık
  dosyalar: küçük dosya problemi çok daha kötü olurdu. Sorgularımız da sensöre göre süzmüyor.

---

## Karar 4 · Kirli veri (Z10)

**Ne?** (`is/sorgular.py` → `temizle()`, tablo `kanit/kirli-veri.csv`)

| Kusur | Ham veride | Tekrar sonrası | Karar |
|---|---|---|---|
| Birebir tekrar eden satır | 6.003 | 0 | biri atıldı (fazladan kopya) |
| `sensor_id` eksik ya da boş | 1.229 | 1.227 | ayrı karantina tablosu (`s3a://islenmis/iot_karantina/`) |
| `bolge` eksik ya da boş | 1.192 | 1.190 | düzeltildi: sensör tablosundaki bölgesi yazıldı |
| `sicaklik` eksik ya da boş | 1.208 | 1.206 | tutuldu, yalnız sıcaklık ortalamasına girmez |
| `nem` eksik ya da boş | 1.151 | 1.150 | tutuldu |
| `titresim` eksik ya da boş | 1.132 | 1.129 | tutuldu, anomali oranının paydasına girmez |

Temiz satır 2.992.770. "Ham" ile "tekrar sonrası" arasındaki fark, kendisi de iki kez yazılmış kirli satırlar.
Adım 6'daki sayım (`kanit/a6-olcum.txt`) ham veride; eksik alan ile boş değeri ayrı sayar
(ör. 2.969 eksik + 2.943 boş = 5.912 kusurlu satır, %0,197). Spark okurken ikisi de boş (null) olur.

**Neden?**
- *Tekrar:* Üretici aynı olayı bilerek ikinci kez yazıyor; bırakırsak sayımlar şişer (idempotentlik, H3).
- *sensor_id yok:* Ölçüm hiçbir sensöre, modele ya da bölgeye bağlanamıyor; hiçbir sorumuza giremez. Silmek
  yerine karantinaya aldık: neden geldiği sonradan incelenebilir, sayısı izlenebilir. Kayıp %0,04.
- *bolge yok:* Sensörler yer değiştirmiyor; bölge sensör tablosunda var. Varsayımı sınadık: bölgesi dolu
  satırların **hiçbirinde** (0) veri ile tablo çelişmiyor (`kanit/a8-toplu.txt`). Düzeltme güvenli.
- *Ölçüm boş:* Satırın öteki ölçümleri doğru. Satırı atarsak sağlam bilgiyi de atarız. Spark'ın ortalama ve
  sayım fonksiyonları boş değeri zaten atlıyor.
- Değer aralıkları makul: sıcaklık 4,3–75,3 °C (üst uç anomaliler), nem 32,3–74,4, titreşim 0–4, zaman
  damgaları 30 günün içinde, 200 sensörün hepsi var (`kanit/a8-denetim.txt`). Aralık dışı kayıt yok.

**Tekrar neden birebir satırla ayıklanıyor, (sensor_id, olay_zamani) anahtarıyla değil?**
(`kanit/a8-denetim.txt`) Anahtarla 6.006 satır silinirdi, birebir karşılaştırmayla 6.003. Fark: birebir
tekrarlar atıldıktan sonra bile **5 farklı satır çifti** aynı sensör ve aynı milisaniyeyi paylaşıyor. Bunlar
gerçek, ayrı ölçümler; anahtarla ayıklasaydık silinirlerdi. Bu veride birebir karşılaştırma daha doğru.
Sınırı: gerçek sistemlerde yeniden gönderilen olay çoğu zaman bayt bayt aynı gelmez (ör. gönderim zamanı
eklenir). Kalıcı çözüm, sensörün her olaya benzersiz bir **olay kimliği** koyması; bu veride yok
(Z11 kırılma noktası adayı).

**Neyi seçmedik?** Kusurlu satırların hepsini atmak (%0,2'lik sağlam ölçümü de atardık) · boş ölçümleri
ortalamayla doldurmak (uydurma değer olurdu, anomali sayımını bozardı).

**Hoca sorarsa:** *"Akış hattı tekrarı nasıl ayıklıyor?"* Akış tarafında (B) aynı tanım kullanılmalı; yoksa
iki hattın sayıları tutmaz. Akışta birebir karşılaştırma için bütün sütunlar ve watermark ile
`dropDuplicates` gerekir (bkz. `rapor/00-is-bolumu.md`, B'ye not).

---

## Karar 5 · Anomali tanımı: titreşim ≥ 1,0

**Ne?** Bir ölçüm, titreşimi 1,0 ve üstündeyse anomalidir (`is/sorgular.py`, `ANOMALI_ESIK`).

**Neden?** Eşik veriden (`kanit/a8-toplu.txt`, titreşim dağılımı):
- Titreşim iki ayrı kümeye ayrılıyor: 0–0,5 arası ~2,99 milyon ölçüm, 1,5–4,0 arası ~12 bin ölçüm.
  **0,5 ile 1,5 arası tamamen boş.** 1,0 boşluğun ortası; eşik 0,6 ile 1,4 arasında nereye konsa sonuç değişmez.
- Tek değişken yetiyor mu? Sensörün kendi medyanından 10 °C'den fazla sapan **12.088** ölçümün hepsinde titreşim
  de ≥ 1. Sıcaklığı sıçrayıp titreşimi normal olan ölçüm **0**, tersi de **0** (`kanit/a8-denetim.txt`).
  Sıcaklık ve titreşim anomalisi hep birlikte geliyor.

**Neyi seçmedik?** Ortalama ± 3 standart sapma gibi istatistiksel bir kural: dağılım iki tepeli olduğu için
standart sapma anlamlı değil; veri zaten iki kümeye net ayrılıyor.

**Hoca sorarsa:** *"Eşiği üreticinin kodundan mı aldınız?"* Hayır, dağılım tablosundan. Yönerge desenlerin
veride gösterilmesini istiyor; tablo `kanit/a8-toplu.txt` içinde.

---

## Karar 6 · Toplu soru S1: bölgelerin günlük sıcaklık deseni (eğilim)

**Ne?** Bölge × Türkiye saati ortalama sıcaklık, anomaliler hariç (`is/sorgular.py`, `s1_bolge_saat`;
`analiz/grafik-1-bolge-saat.png`).

**Bulgu:** Yedi bölgenin hepsinde sıcaklık 15.00'te tepe, 03.00'te dip yapıyor; gün içi fark her bölgede
8,0 °C. Bölgeler yalnız düzeyde ayrışıyor: en soğuk Doğu Anadolu, en sıcak Güneydoğu.

**Neden anomaliler hariç?** Anomaliler sıcaklığı 15–40 °C sıçratıyor ve arızalı sensörlerde günün belli bir
saatinde toplanıyor (Karar 7). Ortalamaya girerlerse o saatte sahte bir tepe oluşur; S1'in sorusu normal
çalışan sensörlerin desenidir.

**Neden Türkiye saati?** Günlük sıcaklık döngüsü yerel güneş saatine bağlı. UTC ile çizersek tepe 12.00'de
görünür ve yorumu karışır.

---

## Karar 7 · Toplu soru S2: hangi sensörler anomali üretiyor? (sıralama, join)

**Ne?** Sensör başına anomali oranı, sensör tablosuyla join ederek modeli ve kurulum yılıyla birlikte
(`s2_sensor_anomali`); iki denetim tablosu: model düzeyinde oran arızalılar dahil ve hariç (`s2_model_ayrimi`),
arızalı sensörlerin gün × saat dağılımı (`s2_arizali_gun_saat`). Grafikler `analiz/grafik-2-sensor-anomali.png`,
`analiz/grafik-3-arizali-gun-saat.png`.

**Bulgu** (`kanit/a8-toplu.txt`):
- **10 sensör** (sensor-146…155) anomali oranında öbürlerinden kopuk: %2,27–2,52. Öteki 190 sensör %0,18–0,43.
  Arası boş; "arızalı" sınırı %1,0 boşluğun ortası (eşiği de veriden seçtik).
- 10 sensörün hepsi TX-200 modeli. Ama **öteki 12 TX-200 sensörü normal** (%0,32), öteki modellerden ayırt
  edilemiyor (%0,29–0,31). Sorun modelde değil, belirli bir sensör grubunda.
- Arızalı grupta anomaliler her gün **tek bir saatte** toplanıyor: günlük anomalilerin ortalama %87,7'si
  (en az %80,8) o günün en yoğun saatinde. Bu saat günden güne değişiyor (30 günde 17 farklı saat).

**Neden sensör düzeyi, model düzeyi değil?** İlk sürümde soruyu model düzeyinde sormuştuk: "TX-200'de anomali
4 kat (%1,24'e %0,30)". Sayı doğru ama yanlış okunuyor: TX-200'lerin hepsini sorunlu gösteriyor. Model
düzeyinde arızalı sensörleri çıkarınca TX-200 %0,32'ye iniyor (`s2_model_ayrimi`). Bu yüzden soruyu sensör
düzeyine indirdik; model sütunu join'den geliyor ve bu ayrımı gösteriyor.

**Hoca sorarsa:**
- *"TX-200'leri değiştirelim mi?"* Hayır; 22 TX-200'ün 12'si sağlam. Arızalı olan 146–155 numaralı 10 sensör.
  Bunların ardışık numaralı olması aynı partiden ya da aynı kurulumdan geldiklerini düşündürüyor; veride bunu
  kesinleştirecek bilgi yok (kurulum yılları 2018–2025 arasında karışık).
- *"Arıza saati sabit mi?"* Hayır, her gün başka saatte (Şekil 10.3). Bu yüzden "her gün saat X'te bakım" gibi bir
  kural işe yaramaz; arızayı akış hattında anlık yakalamak gerekir (B'nin akış sorusu).

---

## Karar 8 · Performans kararı: S2'de broadcast join (Z5)

**Ne?** S2'de 200 satırlık sensör tablosu 3 milyon satırlık olay tablosuna **broadcast join** ile bağlanır;
kodda açık ipucu var (`F.broadcast`).

**Ölçüm** (`is/a8_performans.py` → `kanit/a8-performans.txt`): önce bir ısınma turu (sayılmadı), sonra 5 tur,
her turda iki yöntemin sırası değişerek.

| | Ortalama | Ortanca | Join | Exchange (shuffle) |
|---|---|---|---|---|
| **Broadcast** | **0,52 s** | 0,51 s | BroadcastHashJoin | 2 (+1 BroadcastExchange) |
| Sort-merge (zorlandı) | 1,42 s | 1,36 s | SortMergeJoin | 3 |

Sort-merge **2,76 kat** uzun ve beş turun her birinde daha yavaş.

**Planı okumak** (`kanit/explain-1.txt`, aşağıdan yukarı):
1. `Scan parquet (1)` · `PushedFilters: [IsNotNull(titresim), IsNotNull(sensor_id)]` · `ReadSchema`: 3 sütun
   (Karar 2).
2. `BroadcastExchange (10)` → `BroadcastHashJoin (12)`: sensör tablosu (200 satır, 7,8 KB) her görevin
   belleğine kopyalanıyor; olay tablosu **hiç karıştırılmadan** yerinde join ediliyor.
3. `HashAggregate (14)`: her görev kendi payını sensör başına ön-sayıyor (`partial_count`, `partial_sum`;
   MapReduce'taki combiner).
4. `Exchange (15)` · `hashpartitioning(sensor_id, bolge, model, kurulum_yili, 8)`: `groupBy` yüzünden var. Aynı
   sensörün ara sayıları farklı görevlerde; doğru toplam için aynı yere gelmeleri gerekiyor. Ön-sayım sayesinde
   ağdan 3 milyon satır değil ~1.600 ara satır geçiyor (8 görev × 200 sensör; planda
   `ShuffleQueryStage (16), rowCount=1.60E+3, sizeInBytes=144.6 KiB`).
5. `HashAggregate (18)`: son sayım. `Exchange (21)` · `rangepartitioning(anomali_yuzde DESC, 8)`: `orderBy`
   yüzünden; sonucu sıralamak için değerler aralıklara bölünüyor.

Sort-merge planında (`kanit/explain-2-sortmerge.txt`) **iki** Exchange daha var: `Exchange (4)` 3 milyon
satırlık olay tablosunu, `Exchange (10)` sensör tablosunu `sensor_id`'ye göre karıştırıyor. `groupBy`
Exchange'i ise kayboluyor, çünkü veri zaten `sensor_id`'ye göre dağılmış. Net etki: 1.600 ara satırlık küçük
shuffle'ın yerine 3 milyon satırlık büyük bir shuffle. Fark buradan geliyor.

**Neden açık ipucu?** Spark tabloyu kendi eşiğiyle (10 MB) zaten broadcast ediyordu. İpucu, kararı Spark'ın
tablo boyutu tahminine bırakmamak için: boyut tablosu 200 sensör, 100 kat ölçekte bile birkaç MB kalır. Join
stratejisi böylece bilinçli ve sabit.

**Ölçümün sınırı:** Tek makinede "shuffle" ağdan geçmiyor, aynı süreç içinde diske yazılıp okunuyor. Gerçek bir
kümede sort-merge'ün bedeli (3 milyon satırın ağdan geçmesi) ölçtüğümüz 2,76 kattan büyük olur.

**Çarpıklık var mı?** Yok. `sensor_id`'de en büyük anahtar toplamın %0,52'si (eşit dağılımda %0,50; en büyük ÷
ortalama 1,04, `kanit/a8-toplu.txt`). Spark UI'da 8 görevin süresi 0,3–0,5 s (en uzun ÷ ortanca 1,0); yedi görev ~399 bin, sonuncusu
199,5 bin satır işledi (`kanit/spark-ui-gorev-dagilimi.png`). Tuzlama (salting) gerekmedi.

**Spark UI görüntüleri hakkında:** Görüntüler (`kanit/spark-ui-*.png`) S2'nin ilk, model düzeyindeki
sürümünün çalıştırmasından alındı (Karar 7'de neden değiştirdiğimiz yazılı). Okuma ve görev dağılımı yapısı
aynı: aynı tablo, aynı 8 görev, aynı sütunlar artı `bolge`.

**Hoca sorarsa:** *"Broadcast ne zaman kötü olur?"* Küçük taraf büyüdüğünde: her görevin belleğine kopyalandığı
için yüzlerce MB'lık bir tablo bellek taşmasına yol açar. O zaman sort-merge doğru seçimdir.

---

## Karar 9 · Tablo biçimi Delta: iki sürüm, zaman yolculuğu, yarıda kesme (Z7, Adım 10)

**Ne?** Toplu hattın temiz çıktısı `s3a://tablolar/iot` Delta tablosu (`is/a10_delta.py`):
- **sürüm 0 · ilk yükleme:** ilk 29 gün, overwrite, 2.893.016 satır, 29 dosya
- **sürüm 1 · yeni gün:** 2026-12-08 eklendi, append, 99.754 satır, 1 dosya

Yönergenin "ikinci yazma" için verdiği örneklerden biri "yeni bir gün eklemek". Gerçek bir sistemde günlük toplu
iş her gece bir önceki günü tabloya böyle ekler. (`kanit/a10-delta.txt`)

**Zaman yolculuğu:** `versionAsOf 0` → 2.893.016 satır, 29 gün (son gün 12-07) · `versionAsOf 1` → 2.992.770
satır, 30 gün. SQL karşılığı `SELECT … VERSION AS OF 0` aynı sayıyı verdi.

**Nasıl çalışıyor?** Tablo klasöründe veri dosyalarının yanında bir `_delta_log/` klasörü var. Her yazma oraya
numaralı tek bir JSON dosyası ekliyor: `…000.json` içinde 29, `…001.json` içinde 1 `add` kaydı. Okuyucu
klasörü listelemiyor; günlükte `add` ile kayıtlı dosyaları okuyor. Sürüm, günlükteki son JSON'un numarası.

**Yarıda kesme deneyi** (`is/a10_kesme.sh`; yazma işi toplu işle aynı yol: ham JSON → temizle → overwrite,
3 milyon satır). İş, hedefte ilk yeni veri dosyası göründükten sonra Ctrl+C'nin gönderdiği sinyalle (SIGINT)
kesildi. Kesmeyi elle değil betikle yaptık: kesme anı tekrarlanabilir olsun ve işin gerçekten dosya yazarken
kesildiği kayıtta görünsün diye.

| Hedef · kesme anı | Kesmeden önce | Kesmeden sonra okunan | Kanıt |
|---|---|---|---|
| Delta · ilk dosyadan 1,3 s sonra | 2.992.770 satır, sürüm 1 | **2.992.770 satır, sürüm 1** · 13 yetim dosya | `kanit/a10-kesme-delta.txt` |
| Delta · ilk dosyadan 3,5 s sonra | 2.992.770, sürüm 1 | **2.992.770, sürüm 1** · yetim dosya toplam 38 | `kanit/a10-kesme-delta-2.txt` |
| Çıplak Parquet · dosyalar `_temporary`'deyken | 2.992.770 satır, 30 gün | **okunamıyor** (`UNABLE_TO_INFER_SCHEMA`), klasör boş | `kanit/a10-kesme-parquet.txt` |
| Çıplak Parquet · dosyalar son yerine taşınırken | 2.992.770, 30 gün | **1.995.099 satır, 20 gün, hata yok** | `kanit/a10-kesme-parquet-commit.txt` |

**Neden böyle oluyor?**
- *Delta:* Yeni dosyalar benzersiz adlarla doğrudan tablo klasörüne yazılıyor ama günlüğe giren tek bir JSON
  dosyası olmadan tablonun parçası değiller. İş kesilince o JSON hiç yazılmıyor: tablo 1. sürümde kalıyor,
  yazılmış dosyalar "yetim" kalıyor (klasörde var, günlükte yok). Commit = tek bir nesnenin yazılması; ya oldu
  ya olmadı.
- *Çıplak Parquet, overwrite:* Spark (1) önce eski dosyaları siliyor, (2) yeni dosyaları `_temporary/`
  altına yazıyor, (3) iş sonunda onları tek tek son yerine taşıyor, (4) en son `_SUCCESS` yazıyor.
  - 2. aşamada kesilince: eski veri silinmiş, yeni veri hiç gelmemiş. **Veri kaybı.**
  - 3. aşamada kesilince: dosyaların bir kısmı taşınmış. Okuyucu `_`'yla başlayan klasörleri ve `_SUCCESS`'in
    yokluğunu umursamıyor, eldekini okuyor. Sonuç **sessizce eksik**: 10 gün yok ama hiçbir hata yok. En tehlikeli
    durum bu, çünkü sorgular çalışmaya ve yanlış cevap vermeye devam ediyor.
  - Nesne deposunda "taşıma" atomik bir yeniden adlandırma değil, kopyala + sil. HDFS'te klasör tek işlemde
    yeniden adlandırılır; S3'te dosya sayısı kadar istek gider ve araya kesme girebilir (Karar 3, Z4).

**Neyi seçmedik?**
- *Iceberg:* aynı garantileri verir; kitte Delta hazır olduğu için Delta.
- *Tabloyu iskeletteki gibi her toplu iş çalıştırmasında baştan yazmak:* geçmişte aynı içerikli sürümler
  birikiyordu ve zaman yolculuğu bir şey göstermiyordu. Delta yazmasını `toplu_is.py`'den ayırdık. Tablo her
  kurulumda sıfırdan oluşuyor; geçmişindeki her sürümün bir anlamı var.

**Hoca sorarsa:**
- *"Yetim dosyalar ne olacak?"* `VACUUM` günlükte olmayan ve saklama süresinden (varsayılan 7 gün) eski dosyaları
  siler. Çalıştırmadık. VACUUM eski sürümlerin dosyalarını da siler, yani zaman yolculuğunu o süreyle sınırlar.
  Saklama süresi, "ne kadar geriye dönmek istiyoruz?" sorusunun cevabı.
- *"İki iş aynı anda yazarsa?"* S3'te Delta varsayılan olarak tek yazıcı varsayar. S3'ün "yoksa yaz" garantisi
  yok, iki eşzamanlı commit aynı numarayı yazabilir. Çok yazıcı için ayrı bir kilit deposu gerekir
  (Delta'da DynamoDB). Bizim hatta tabloya yalnız toplu iş yazıyor.
- *"Tablo biçimi olmasaydı hangi hatayı yaşardınız?"* Yukarıdaki son iki satır: ya veri kaybı ya da hata
  vermeyen eksik sonuç.
- *"Ctrl+C'yi elle yapmadınız mı?"* Ctrl+C terminalin işe SIGINT göndermesidir; betik aynı sinyali gönderiyor.
  Farkı, kesme anının kayıtlı ve tekrarlanabilir olması.

---

## Karar 10 · Kırılma deneyi: toplu iş yazarken S3'ü durdurmak (Z11, Adım 14)

**Ne?** `is/kirilma_s3.sh`: toplu işin Delta'ya yazması başlar, ilk dosya depoya düşünce `docker compose stop s3`.
İki senaryo: depo geri gelmiyor · depo 20 s sonra geri geliyor. Tam metin: `rapor/11-kirilma.md`, A'nın kısmı.

**Neden bu deney?** Yönergenin örneklerinden biri ("toplu iş yazarken depo giderse?"). Bizim hattın en zayıf
noktası da bu: bütün veri (ham, Parquet, Delta) tek bir SeaweedFS kapsayıcısında.

**Sonuç** (`kanit/kirilma-deneyi-s3-uzun.txt`, `-kisa.txt`):

| | Uzun kesinti | Kısa kesinti (22,1 s) |
|---|---|---|
| İş | 307 s sessiz bekleme, sonra `UnknownHostException` ile düştü | toparlandı, tamamlandı |
| Süre | — | yazma 73,7 s (kesintisiz 13,6 / 15,9 s) |
| Hata satırı | var | **yok** |
| Delta tablosu | sürüm 1, 2.992.770 satır, bozulmadı | sürüm 2, 2.992.770 satır |

**Hoca sorarsa:**
- *"Neden 5 dakika bekledi?"* S3A istemcisi bağlantı hatasını geçici sayıp yeniden deniyor: SDK 20 deneme, S3A 7
  deneme, aralarında artan bekleme (`fs.s3a.attempts.maximum`, `fs.s3a.retry.limit`, `fs.s3a.retry.interval`;
  işin çıktısına yazdırdık). Kısa kesintiyi bu kurtardı, uzun kesintide de hatayı 5 dakika geciktirdi.
- *"Bu ayarları değiştirir miydiniz?"* Tek başına hayır; senaryomuzda toplu iş için gecikme sınırı dakikalar
  değil saatler mertebesinde. Asıl eksik izleme: kısa kesinti hiçbir hata bırakmıyor, ancak süre alarmı yakalar.
- *"Akış hattına ne olur?"* Denemedik (B'nin alanı). Beklenen: Kafka olayları saklamaya devam eder, akış işinin
  S3'e yazması düşer, depo dönünce checkpoint'ten devam eder. B'nin `stop kafka` deneyiyle birlikte yazılabilir.
