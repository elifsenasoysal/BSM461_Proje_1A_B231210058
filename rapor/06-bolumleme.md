# 6. Bölümleme, çoğaltma, tutarlılık · Z3

> Sorumlu: B · Önerilen uzunluk: 2 sayfa · Ölçümlerin ayrıntısı: `kanit/bolum-dengesi.txt`, `kanit/kafka-bolum-dagilimi.txt`

Bütün ölçümler tek makinede alındı: Acer Extensa 215-54G (i5-1135G7, 16 GB), Windows 11, Docker Desktop (WSL2)
8,2 GB bellek ve 8 CPU, Spark `local[*]`, sürücü belleği 1 GB. Veri: Bölüm 5 ve 7'deki toplu veri ile aynı,
2026-11-09 … 2026-12-08 arasındaki 30 gün (UTC). Veri `is/toplu_veri_yeniden_uret.py --uretim-gunu 2026-12-09` ile
aynı üretim tarihiyle yeniden üretildi. Ham satır 3.000.000, temizlemeden sonra 2.992.770; ikisi de
`kanit/a8-toplu.txt` ile aynı. Dengeyi ödevin istediği gibi **8 bölümle** ölçtük; her aday için iki bölümleme işlevi
kullandık: Spark'ın `repartition(8, anahtar)` işlemi ve Kafka üreticisinin varsayılan bölümleyicisi
(librdkafka `consistent_random`: `crc32(anahtar) % bölüm sayısı`, hesapla).

## 6.1 Aday anahtarlar: hangisinde sıcak nokta var?

**Ne yaptık?** Üç tek anahtarı (`sensor_id`, `bolge`, `tarih`) ve bunların üç bileşiğini aynı 2.992.770 satırda
8 bölüme dağıttık. İki sayı ölçtük: en büyük anahtarın toplamdaki payı ve en dolu bölümün satırı ÷ ortalama bölüm
satırı (1,00 tam denge, 8,00 her şey tek bölümde). Toplam dağılım 30 günü birlikte sayıyor. Bu yüzden aynı
ölçümü her UTC olay saatinin kayıtları için ayrıca yaptık (`olay_zamani`'na göre; Kafka'ya varış zamanına göre
değil) ve 720 saatin ortancasını da yazdık.

*Tablo 6.1 · Aday anahtarlar, 8 bölüm (`kanit/bolum-dengesi.txt`, §1, §2, §4)*

| Aday | Anahtar | En büyük anahtarın payı (eşit dağılımda) | En dolu ÷ ort., Spark | En dolu ÷ ort., Kafka hesabı | Saatlik ortanca, Spark | Boş bölüm, Spark |
|---|---|---|---|---|---|---|
| `sensor_id` | 200 | %0,52 (%0,50) | 1,35 | 1,06 | 1,35 | 0 |
| `bolge` | 7 | %14,60 (%14,29) | **3,44** | **2,33** | 3,44 | **4** |
| `tarih` | 30 | %3,34 (%3,33) | 1,87 | 1,33 | **8,00** | 0 |
| `bolge` + `tarih` | 210 | %0,49 (%0,48) | 1,30 | 1,11 | 2,40 | 0 |
| `bolge` + `sensor_id` | 200 | %0,52 (%0,50) | 1,25 | 1,11 | 1,25 | 0 |
| `tarih` + `sensor_id` | 6.000 | %0,02 (%0,02) | 1,07 | 1,02 | 1,29 | 0 |

**Ne gördük?**
- **Anahtar çarpıklığı hiçbir adayda yok.** En büyük anahtarın payı her adayda eşit dağılımdaki payın hemen üstünde.
- **`sensor_id`:** Spark'taki 1,35 tek bir anahtardan gelmiyor; en büyük sensör toplamın yalnız %0,52'si. 200 anahtar
  8 bölüme ortalama 25'er düşüyor ve Spark'ın hash işlevi bazı bölümlere daha çok sensör atıyor. Kafka'nın crc32'si
  aynı anahtarları daha dengeli dağıtıyor (1,06).
- **`bolge`: sıcak nokta.** 7 bölge 8 bölüme dağıtılınca en az bir bölüm zorunlu olarak boş kalıyor. Spark'ta 4 bölüm
  boş ve en dolu bölüm ortalamanın 3,44 katı. Burada sorun en büyük bölgenin payı değil, anahtar sayısının bölüm
  sayısından az olması.
- **`tarih`: zamansal sıcak nokta.** Toplamda 1,87 ılımlı görünüyor. Ama aynı UTC olay saatindeki kayıtların hepsi
  aynı tarihi taşıdığı için tek bölüme düşüyor (720 saatin hepsinde 8,00). Toplam dağılım bunu gizliyor; saatlik
  ölçümü bu yüzden ekledik. Bu deney kayıtları Kafka'ya varış zamanına göre gruplamadı; Kafka'nın yazma yükünü
  ölçmedi.

## 6.2 Seçilen anahtar ve sıcak nokta çözümü

**Kafka mesaj anahtarı ve akış işinin durum anahtarı: `sensor_id`.**
- **Neden?** İki akış sorusu da sensör başına (S3: sensörün son 10 dakikadaki anomali oranı, S4: susan sensör).
  Kafka, aynı anahtarlı kayıtları aynı bölüme yazar; böylece bir sensörün kayıtları tek bölümde ve o bölümün içinde
  yazılış sırasıyla durur. Bir olayın tekrarı da aynı anahtarı taşıdığı için aynı bölüme yazılır.
- **Gerçek konuda sınadık** (`kanit/kafka-bolum-dagilimi.txt`): `sensorler` konusunun 3 bölümündeki 83.498 kaydın
  hepsini okuduk. Bölüm payları %34,00 · %29,08 · %36,92, en dolu ÷ ortalama **1,11**. Birden çok bölümde görünen
  anahtar 0. Gerçek bölüm numarası `crc32(anahtar) % 3` hesabıyla 83.480 anahtarlı kaydın hepsinde eşleşti. Kalan
  18 kayıt anahtarsız: `sensor_id` alanı hiç olmayan kirli kayıtlar, librdkafka onları rastgele bölüme yazıyor.
  `sensor_id` değeri boş olan 16 kayıt ise `"None"` metniyle anahtarlanıp hep bölüm 0'a gidiyor.
- 8 bölüm için hesaplanan denge 1,06, saatlik ortanca 1,09. **Sıcak nokta yok; çözüm gerekmedi.**
- **Neden bileşik anahtar değil?** `tarih + sensor_id` en dengeli aday (1,07 / 1,02), ama aynı sensör gece yarısında
  bölüm değiştiriyor: gece yarısını kesen 10 dakikalık bir pencerenin olayları iki göreve bölünüyor ve sensör içi sıra
  kayboluyor. Tuzlama (`sensor_id` + rastgele ek) da aynı bedeli getirir ve sensör başına sonucu birleştirmek için
  ikinci bir toplama ister. Anahtar çarpıklığı olmadığı için bu bedeli ödemedik.

**Sıcak nokta çözümü: anahtara `sensor_id` eklemek** (Tablo 6.2). `bolge` ve `tarih` sıcak noktalarını bileşik
anahtarla çözdük ve aynı veride önce/sonra ölçtük.

*Tablo 6.2 · Sıcak nokta çözümü, en dolu ÷ ortalama, önce → sonra (`kanit/bolum-dengesi.txt`, §3)*

| Değişiklik | Spark, toplam | Kafka hesabı, toplam | Spark, saatlik ortanca | Boş bölüm, Spark |
|---|---|---|---|---|
| `bolge` → `bolge` + `sensor_id` | 3,44 → **1,25** | 2,33 → **1,11** | 3,44 → 1,25 | 4 → 0 |
| `tarih` → `tarih` + `sensor_id` | 1,87 → **1,07** | 1,33 → **1,02** | 8,00 → **1,29** | 0 → 0 |

**Bu sıcak noktalar bizim hattımızda nerede önemli?**
- **`bolge`:** Ölçtüğümüz, satırlar `bolge` anahtarıyla 8 bölüme dağıtıldığındaki dengedir (Tablo 6.1). S1 bölgeye
  göre topluyor, ama S1'in kendi karıştırma aşamasındaki dağılımı ölçmedik; kayıtlı plan yalnız S2'nin
  (`kanit/explain-1.txt`). `bolge`'yi Kafka ya da depolama bölüm anahtarı olarak kullanmadık.
- **`tarih` dosya düzeninde bir dizin bölümü, hash bölümü değil** (Bölüm 5.2). Okuyan sorgu yalnız gerekli günlerin
  klasörünü açıyor. Tablo 6.1'deki 1,87, bu bölümdeki deneyin sonucudur: `repartition(8, tarih)` sonrası en dolu
  bölümde 698.270, en boş bölümde 99.719 satır. Bölüm 5.2'deki günde tek dosya yazan `repartition("tarih")` adımının
  görev dağılımını ayrıca ölçmedik. Akış tarafında `tarih` hiçbir yerde anahtar değil.

## 6.3 Bir olay iki kez gelirse sonuç değişiyor mu?

**Ne yaptık?** Üretici olayların küçük bir kısmını bilerek ikinci kez gönderiyor. Toplu veride 3.000.000 satırın
**6.003**'ü birebir tekrar, yani %0,20 (`kanit/a8-toplu.txt`). S2'yi (sensör başına anomali oranı) aynı ham satırlarda
iki kez çalıştırdık: biri tekrarları ayıklayarak (toplu işteki hâli), biri ayıklamadan. İki çalıştırma arasında başka
bir fark yok.

*Tablo 6.3 · Tekrarların S2'ye etkisi (`kanit/bolum-dengesi.txt`, §5)*

| | Ayıklanmış | Ayıklanmamış | Fark |
|---|---|---|---|
| Temiz satır | 2.992.770 | 2.998.771 | +6.001 |
| S2 ölçüm toplamı | 2.991.641 | 2.997.639 | +5.998 |
| S2 anomali toplamı | 12.094 | 12.114 | +20 |
| Anomali oranı değişen sensör (3 ondalıklı `anomali_yuzde`) | | | 123 / 200 |
| En büyük oran farkı | sensor-120 %0,346 | %0,358 | 0,012 puan |
| Arızalı listesi (10 sensör) ve oranı en yüksek 10 sensörün sırası | | | aynı |

Temiz satır farkı 6.001: iki tekrarın `sensor_id`'si boş, iki çalıştırmada da karantinaya gidiyorlar. Ayıklanmış
çalıştırmanın sonucu A'nın `analiz/sonuc/s2_sensor_anomali.csv` dosyasıyla birebir aynı.

**Sonuç:** Bu veri kümesinde arızalı sensör listesi ve oranı en yüksek 10 sensörün sırası değişmedi. Oranlar ise
değişti: 200 sensörün 123'ünde 3 ondalıklı oran farklı, anomali toplamı 20 fazla. Bu sonucu başka veri kümelerine
genellemiyoruz. Toplu işte tekrar ayıklama (`dropDuplicates`) kalıyor (Bölüm 7).

**Akışta:** Watermark deneyinin iki koşusunda Kafka girişinde 56 ve 69 tekrar kaydı gözlendi (aynı gövde, doğrudan
sayım; giriş kaydının %0,19'u ve %0,23'ü; Bölüm 8.3, `kanit/akis-watermark-deneyi.txt`). Deney sorgusu tekrarları
ayıklamadı. Bu kayıtların kaçının çıktı sayımına girdiğini ayrıca ölçmedik. Üreticinin idempotent olması bunları
engellemiyor: idempotence yalnız ağ yeniden denemesinden doğan kopyaları ayıklıyor, üreticinin ikinci, ayrı
gönderimini değil. Olayda bir olay kimliği alanı yok; tekrar, gövdenin birebir aynı olmasıyla tanınıyor. Akış işinde
ayıklama watermark ile sınırlı `dropDuplicates` olacak (bellek hesabı Bölüm 4.5).

## 6.4 Çoğaltma: kitte kaç kopya, üretimde kaç?

*Tablo 6.4 · Bileşenlerin kopya sayısı*

| Bileşen | Kitte | Kanıt | Üretimde | Neden |
|---|---|---|---|---|
| Kafka `sensorler` konusu (3 bölüm) | 1 kopya: tek düğüm, `ReplicationFactor: 1`, `Isr: 1` | `kanit/z0_z11_tek_kafka_dugumu.txt` | 3 kopya, 3 düğüm (ayarlar Tablo 6.5) | Bir düğüm kaybında hem yazma sürer hem onaylanmış kayıt en az bir kopyada kalır |
| Kafka iç konuları (tüketici ofsetleri, işlem durumu) | 1 kopya | `docker-compose.yml` satır 33–35 | 3 kopya | Tüketici konumu ve idempotent üretici durumu tek düğümle kaybolmasın |
| Nesne deposu (SeaweedFS: `ham`, `islenmis`, `tablolar`) | 1 asıl kopya, 0 ek replika (çoğaltma kodu `000`, tek veri düğümü) | `kanit/seaweedfs-cogaltma.txt` | 3 kopya (ör. `011`: 1 asıl + aynı veri merkezinde başka rafta 1 + aynı rafta başka sunucuda 1 ek replika) ya da silme kodlaması | Ham veri 30 gün saklanan tek kaynak; toplu iş ve Delta tablosu ona dayanıyor. Tek düğüm durunca hat duruyor (Bölüm 11, `kanit/kirilma-deneyi-s3-*.txt`) |
| Delta tablosu | Nesne deposundaki 1 kopya | `kanit/seaweedfs-cogaltma.txt` (`tablolar`) | Deponun kopya sayısı | Delta kendi kopyasını tutmaz. Zaman yolculuğundaki eski sürümler veri geçmişidir, kopya değil |
| Akış checkpoint'i | 1 kopya (`s3a://islenmis/_checkpoint/`) | `is/akis_iskelet.py`; `islenmis` satırı | Çoğaltmalı nesne deposu | İş düşerse checkpoint ve Kafka'dan devam eder; checkpoint kaybolursa nereden devam edeceğini bilemez |
| Spark yürütücüleri | Veri kopyası tutmaz (`local[*]`) | `spark-defaults.conf` | En az 2 yürütücü | Kaybolan görev girdisinden yeniden hesaplanır; girdi Kafka'da ve nesne deposunda kalıcı |
| Servis deposu (MongoDB 7.0) | 1 kopya, tek düğüm | `docker-compose.yml`, `kanit/servis-mongo.txt`, Bölüm 9 | Ekip kararı | Tek düğüme erişim kesilirse servis sorguları ve yeni sonuçların yüklenmesi durur |

SeaweedFS çoğaltma kodu `xyz`: x başka veri merkezlerindeki, y aynı veri merkezinde başka raflardaki, z aynı rafta
başka sunuculardaki ek replika sayısı; toplam kopya 1 + x + y + z (SeaweedFS belgesi, "Replication").

## 6.5 Tutarlılık: ağ bölünmesinde ne olur?

**Kafka ayarları: kit ve önerilen üretim.** Kafka belgesinden aktarılan davranışlar kitin kendi imajındaki
Kafka 4.0.0 belgesinden alındı (`/opt/kafka/site-docs`). Kitteki değerler `kanit/kafka-cogaltma-ayarlari.txt`,
`docker-compose.yml` ve `araclar/uretici.py`'den.

*Tablo 6.5 · Kafka çoğaltma ve teslim ayarları*

| Ayar | Kitte | Kaynak | Önerilen üretim | Belgeye göre etkisi |
|---|---|---|---|---|
| Düğüm | 1 (broker ve controller aynı süreçte) | compose satır 25, 31 | 3 | |
| `sensorler` kopya sayısı | 1 (`ReplicationFactor: 1`, `Isr: 1`) | `kanit/kafka-cogaltma-ayarlari.txt` §3 | 3 | |
| `min.insync.replicas` (**yazma için ISR alt sınırı**; konu ve broker ayarı) | 1 (Kafka varsayılanı) | `kanit/kafka-cogaltma-ayarlari.txt` §1, §2 | 2 | ISR'deki kopya sayısı bu değerin altına düşerse `acks=all` yazmaları reddedilir; üretici `NotEnoughReplicas` hatası alır. `acks` 0 ya da 1 olan yazmalara uygulanmaz (konu ayarları) |
| `unclean.leader.election.enable` | `false` (Kafka varsayılanı) | `kanit/kafka-cogaltma-ayarlari.txt` §1, §2 | `false` | ISR dışındaki geride kalmış kopya lider seçilmez; ISR'deki kopyalar dönene kadar bölüm erişilemez kalır (belge, tasarım bölümü "Unclean leader election: What if they all die?") |
| `replica.lag.time.max.ms` | 30.000 ms (varsayılan) | `kanit/kafka-cogaltma-ayarlari.txt` §1 | 30.000 ms | Bu süre boyunca liderden kayıt istemeyen ya da liderin son ofsetine yetişemeyen takipçi ISR'den çıkarılır (broker ayarları) |
| `offsets.topic.replication.factor` | 1 | compose satır 33; `kanit/kafka-cogaltma-ayarlari.txt` §1 | 3 (Kafka varsayılanı) | |
| `transaction.state.log.replication.factor` / `.min.isr` | 1 / 1 | compose satır 34–35; `kanit/kafka-cogaltma-ayarlari.txt` §1 | 3 / 2 (Kafka varsayılanları) | |
| Üretici `acks=all` (**o anki ISR'nin tamamından onay**; üretici ayarı) | `all` | `uretici.py` satır 275, 368 | `all` | Lider kaydı, o an ISR'de olan bütün kopyalar alınca onaylar. Kopya sayısının alt sınırını `acks` değil `min.insync.replicas` koyar: ISR tek kopyaya inmişse ve alt sınır 1 ise `acks=all` yazması tek kopyayla onaylanır. En az bir ISR kopyası yaşadıkça onaylanmış kayıt kaybolmaz (üretici ayarları; tasarım bölümü "Availability and Durability Guarantees") |
| Üretici `enable.idempotence` | açık | `uretici.py` satır 272, 275 | açık | Yeniden denemede kopya oluşmaz; ikinci, ayrı gönderimi ayıklamaz (6.3) |
| Üretici `message.timeout.ms` | 300.000 ms (librdkafka 2.6.1 varsayılanı; üretici ayarlamıyor) | librdkafka `CONFIGURATION.md` | ekip kararı | Kaydın yeniden denemeler dahil teslim için bekleyebileceği en uzun süre; aşılınca teslim hatası |

**Ağ bölünmesinde hangi bileşen hangi koşulda yazmayı reddeder?** (belgeye dayalı; kitte denenmedi)
- **Kafka, önerilen üretim ayarlarıyla:** Bir bölümün ISR'sindeki kopya sayısı `min.insync.replicas` (2) altına
  düşerse bölüm `acks=all` yazmalarını reddeder (`NotEnoughReplicas`). 30 s boyunca liderden kayıt istemeyen ya da
  ona yetişemeyen takipçi ISR'den çıkarılır (`replica.lag.time.max.ms`). Yani bölünme liderle iki takipçiyi
  ayırırsa, ISR küçüldükten sonra yazmalar reddedilir. Bütün ISR kopyalarına ulaşılamazsa
  `unclean.leader.election.enable=false` yüzünden bölüm erişilemez kalır; geride kalmış kopya lider yapılmaz.
  Üretici reddedilen kaydı `message.timeout.ms` dolana kadar yeniden dener, sonra teslim hatası verir. Belge bu iki
  konu ayarını, mesaj dayanıklılığını erişilebilirliğe tercih etmenin yolu olarak tanımlıyor (tasarım bölümü
  "Availability and Durability Guarantees").
- **Kafka, kit ayarlarıyla:** Tek kopya olduğu için ISR yalnız lider. `min.insync.replicas=1` olduğundan lider
  ulaşılabilir oldukça yazma kabul edilir; lidere ulaşılamazsa yazacak başka kopya yok. Bunu denemedik (Bölüm 11.5).
- **SeaweedFS, çoğaltmalı kurulumda:** Belgeye göre yazma, çoğaltma kodunun istediği kopya sayısına ulaşılabiliyorsa
  kabul edilir; kopyalardan biri yazılamazsa bütün yazma başarısız olur ve eksik kopyalı birim salt okunur hâle gelir
  (W = N, R = 1). Kitte tek düğüm ve `000` olduğundan bu koşul oluşmaz; tek bir kopya vardır. Kitte ölçülen yalnız
  düğümün durdurulması: toplu işin Delta'ya yazması kısa kesintide uzadı, uzun kesintide ~5 dk sonra düştü
  (Bölüm 11, `kanit/kirilma-deneyi-s3-*.txt`).
- **MongoDB, kit ayarlarıyla:** Tek düğüme erişim kesilirse servis sorguları ve yeni sonuçların yüklenmesi durur.
  Yükleme ve sorgu ölçümleri Bölüm 9'da.

**Bölünme yokken: dayanıklılık ve onay gecikmesi.** Önerilen Kafka tasarımında üretici `acks=all` ile yazıyor. Bu,
onay gecikmesi pahasına dayanıklılığı seçmek demek: lider, kaydı o an ISR'de olan bütün kopyalar alana kadar
onaylamaz ve üretici bu süreyi bekler. Belge `acks` ayarını gecikme ile dayanıklılık arasındaki bir tercih olarak
anlatıyor (tasarım bölümü 4.8 "Replication"). Tüketicinin bir kaydı görebilmesi için kayıt ISR'deki bütün
kopyalara yazılmış olmalı ve ISR boyutu en az `min.insync.replicas` kadar olmalıdır. Bu koşullar üreticinin `acks`
ayarından bağımsızdır (aynı bölüm). Kitte ISR tek kopya olduğundan `acks=all` başka kopya beklemiyor; onay
gecikmesinin maliyetini ölçmedik. Sistemin bütünü için C/A seçimi ve PACELC sınıfı ekip kararına bırakıldı.

**Deneylerimizin bu konudaki kapsamı:** Watermark deneyi (Bölüm 8.3) yalnız üreticinin bilerek ürettiği, en fazla
30 dk gecikmeli olaylarla yapıldı: %15 geç veride sayıma girmeyen olay %0,56, %30'da %1,18. Bir ağ bölünmesinde
üreticinin bekletip sonra gönderdiği olayların ne kadar geciktiği ve watermark içinde kalıp kalmadığı ölçülmedi.
Kafka'da onaylanmış bir kaydın bölünmede kaybolmadığı da kitte sınanmadı; yukarıdaki maddeler belgedeki garantilerdir.

_(Ağ bölünmesinde C mi A mı seçildiği ve PACELC sınıfı ekip kararıyla tamamlanacak.)_
