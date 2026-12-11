# Ek B · Akış ve servis ayrıntıları

> Bu ek, sayfa sınırı nedeniyle Bölüm 6.5, 8.7 ve 9.3'ün ayrıntılarını içerir. Metin B'nin yazdığı haliyledir; gövdede yalnız özet ve karar kaldı.

## B.1 Tutarlılık ayrıntısı (Bölüm 6.5): Kafka ayarları ve ağ bölünmesi

**Kafka ayarları: kit ve önerilen üretim.** Kafka belgesinden aktarılan davranışlar kitin kendi imajındaki
Kafka 4.0.0 belgesinden alındı (`/opt/kafka/site-docs`). Kitteki değerler `kanit/kafka-cogaltma-ayarlari.txt`,
`docker-compose.yml` ve `araclar/uretici.py`'den.

*Tablo B.1 · Kafka çoğaltma ve teslim ayarları*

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

## B.2 Konu tasarımı ve üretici ayarları ayrıntısı (Bölüm 8.7)

**Hedef hız.** Kartta 15.000 ölçüm/s **ortalama hızdır**; tepe yük ayrı satırda "en yoğun saatte ortalamanın 4 katı"
olarak verilmiş (`kanit/senaryo.txt`). Bölüm 4.3'teki karara göre alım ve akış işleme tepeye göre planlanıyor;
ortalamaya göre kurulan konu tepe saatinde saniyede 45.000 olay geride kalır. Bu yüzden hesapta tepe kullanıldı:

T<sub>tepe</sub> = 4 × 15.000 = **60.000 olay/s** ≈ 60.000 × 143,5 B = **8,6 MB/s** ham JSON (Bölüm 4.2)

**Formül.** Bir Kafka bölümünü aynı anda tek tüketici görevi okur ve en dolu bölüm ortalamanın s<sub>P</sub> katı yük
alır:

P ≥ ⌈ T<sub>tepe</sub> × s<sub>P</sub> / c ⌉, c = min(c<sub>üretici</sub>, c<sub>tüketici</sub>)

- s<sub>P</sub>: P bölümde en dolu ÷ ortalama bölüm yükü, anahtar `sensor_id` (Bölüm 6.2).
- c<sub>üretici</sub>: üretim ayarlarıyla (`acks=all`, idempotent, lz4, 3 kopya, `min.insync.replicas` 2) tek bölüme
  sürekli yazılabilen en yüksek hız. c<sub>tüketici</sub>: tek bölümü okuyan akış görevinin geride kalmadan
  okuyabildiği en yüksek hız.

**c ölçülmedi; formüle bir c değeri koymadık.** Kitte hiçbir koşu bir bölümü doyurmadı (Tablo B.2). Formülü ters
çevirip her aday P için en dolu bölümün taşıması gereken yükü hesapladık (Tablo B.3).

*Tablo B.2 · Kitteki 3 bölümlü kurulumda gözlenen*

| | Gözlenen | Kaynak |
|---|---|---|
| Kurulum | 3 bölüm, 1 kopya, tek düğüm; üretici `acks=all`, idempotent, lz4, `linger.ms` 20 | `kanit/z0_z11_tek_kafka_dugumu.txt`, `araclar/uretici.py` satır 275–276 |
| Bölüm dengesi (50 olay/s koşuları, 83.498 kayıt) | paylar %34,00 · %29,08 · %36,92; en dolu ÷ ort. **1,11**; birden çok bölümde görünen anahtar 0 | `kanit/kafka-bolum-dagilimi.txt` |
| Kafka kayıt zaman damgası → Spark batch commit'i, en büyük (50 olay/s, watermark deneyi) | 11,9 s ve 12,1 s; uyarının teslimi dahil değil | 8.4 |
| En yüksek denenen yük (C, tepe deneyi, başka makine) | hedef 3.000 → işin okuma hızı 2.647 olay/s; birikme 0; batch en büyük 1,3 s | Bölüm 11.4, `kanit/kirilma-deneyi-tepe.txt` |
| Aynı koşuda bölüm başına ortalama yük (hesap, ölçüm değil) | 2.647 ÷ 3 ≈ 880 olay/s ≈ 0,13 MB/s | |

Bu değerler bölüm kapasitesi değildir: hiçbir koşuda birikme oluşmadı. Üretici her saniye `--hiz` kadar olay gönderip
1 s uyuyor (`araclar/uretici.py` satır 285–303); en yüksek koşuda hızı bu döngü belirledi. Konu tek kopya olduğu için
`acks=all` takipçi beklemedi. ~980 olay/s, üreticinin toplam hızının 3'e bölünmesiyle bulunan **bölüm başına
ortalamadır**; o koşuda bölümlerin ayrı ayrı yükü ölçülmedi. 50 olay/s koşuları dağılımı ve anahtar–bölüm eşlemesini
gösteriyor, 15.000 olay/s'i taşıyabildiğimizi göstermiyor.

*Tablo B.3 · Tepe yükte (60.000 olay/s) en dolu bölümün taşıması gereken yük (hesap)*

| P | Ortalama bölüm yükü T/P | s<sub>P</sub>, anahtar sayısı | s<sub>P</sub>, kayıt ağırlıklı | En dolu bölüm (kayıt ağırlıklı) | Ham JSON |
|---|---|---|---|---|---|
| 3 (kit) | 20.000 | 1,09 | 1,10 | 21.903 olay/s | 3,14 MB/s |
| 6 | 10.000 | 1,23 | 1,22 | 12.215 olay/s | 1,75 MB/s |
| **8** | 7.500 | 1,04 | 1,06 | **7.963 olay/s** | **1,14 MB/s** |
| 9 | 6.667 | 1,26 | 1,28 | 8.564 olay/s | 1,23 MB/s |
| 12 | 5.000 | 1,38 | 1,39 | 6.955 olay/s | 1,00 MB/s |

İki sütun da aynı eşlemeyi kullanıyor: `crc32(anahtar) % P` ile 200 sensör anahtarı (`sensor-001` … `sensor-200`)
bölümlere atandı; s<sub>P</sub> = en dolu bölüm ÷ ortalama bölüm.
- **Anahtar sayısı:** her sensör 1 sayıldı (sensörlerin eşit yük taşıdığı varsayımı).
- **Kayıt ağırlıklı:** her sensör, 30 günlük toplu veride temizlik sonrası ölçüm sayısıyla ağırlıklandırıldı
  (`analiz/sonuc/s2_sensor_anomali.csv`, `olcum` sütunu, toplam 2.991.641). En dolu bölüm ve MB/s bu sütundan.

Sağlama: kayıt ağırlıklı yöntem P = 8'de Bölüm 6.2'deki 1,06'yı verir (2.992.770 satırla hesap). P = 3'te 1,10, gerçek
konuda ölçülen 1,11'e yakın (Tablo B.2).

**Başlangıç adayı: üretimde 8 bölüm.** Bu bir başlangıç değeri; tek bölüm kapasitesi ölçülüp aşağıdaki koşul
sağlanınca kesinleşir.
- 200 anahtarla 8 bölüm, adaylar arasında en dengeli (1,06). 9 ve 12 bölüme çıkınca denge 1,28 ve 1,39'a
  bozuluyor: 8 → 12 ortalama yükü %33 azaltırken en dolu bölümü yalnız %13 azaltıyor. 9 bölüm düğüm sayısının
  (3) katı olduğu hâlde en dolu bölümü 8'den daha yüklü.
- Dengeyi 8 bölümle gerçek kayıtlarda zaten hesapladık: toplamda 1,06, saatlik ortancada 1,09 (Bölüm 6.2).
- Spark'ın Kafka kaynağı varsayılan olarak her Kafka bölümünü bir göreve verir; 8 bölüm 8 paralel okuma görevi
  demek. Pencere ve tekrar ayıklama durumu ise anahtara göre karıştırılan Spark bölümlerinde tutulur; Kafka bölüm
  sayısı durum belleğini bölmez (bellek: Bölüm 4.5).
- Bedeli: 8 liderlik 3 düğüme eşit bölünmez; mümkün dağılımlardan biri 3/3/2'dir. Bu dağılımda en fazla lideri
  olan düğüm 8 liderliğin 3'ünü taşır. O düğümün trafik payı ise hangi bölümlerin lideri olduğuna ve bu bölümlerin
  yüküne bağlıdır; bunu hesaplamadık.

**Adayın koşulu:** c ≥ 7.963 olay/s (≈ 1,14 MB/s ham JSON), hem üretici hem tüketici tarafında, üretim
ayarlarıyla. Kitteki en yüksek koşunun bölüm başına ortalaması (~980 olay/s, hesap) bunun yaklaşık 1/8'i; bu koşul
sınanmadı. 8 bölüm kesinleşmeden önce iki adımda doğrulanır:
1. **Tek bölüm kapasitesi:** üretim kümesinde tek bölümlü bir konuya yukarıdaki ayarlarla yazıp doyma hızını, aynı
   bölümü akış işiyle okuyup birikmenin büyümeye başladığı hızı ölçmek. c bu değerden küçük çıkarsa P formülle
   yeniden seçilir (s<sub>P</sub>, P'ye bağlı olduğu için Tablo 8.5 satır satır sınanır).
2. **8 bölüm birlikte:** önerilen üretim ayarlarıyla (3 düğüm, 3 kopya, `min.insync.replicas` 2, `acks=all`,
   idempotent) 8 bölümlü konuya 60.000 olay/s hedefiyle yazarken akış işini çalıştırmak ve her bölümde tüketici
   birikiminin (Kafka'daki son ofset − işin okuduğu son ofset) büyümediğini doğrulamak. Tek bölüm ölçümü, bölümlerin
   aynı düğümleri, ağı ve akış işini paylaştığı durumu göstermez.

Kart ortalamasında (15.000 olay/s) 8 bölümde en dolu bölüm ≈ 15.000 / 8 × 1,06 ≈ 1.990 olay/s taşır.

**Varsayımlar:**
- Sensörler arası yük oranı kitteki gibi (en büyük sensör payı %0,52, Bölüm 6.1). Kartta sensör sayısı yok. Gerçek
  ağda anahtar sayısı 200'den çok fazlaysa s<sub>P</sub> 1'e yaklaşır; o zaman düğüm sayısının katı (9 ya da 12)
  tercih edilir.
- Olay boyutu ham JSON 143,5 B (Bölüm 4.1). Kafka'daki kayıt boyutu (lz4 sıkıştırma, kayıt başlığı) ölçülmedi.
- Tepe, kartın verdiği saatlik 4 kat. Saat içindeki kısa dalgalanmalar kartta yok; onlar için pay eklenmedi.
- Büyüme payı eklenmedi. Kafka'da bölüm sayısı azaltılamaz; artırılınca `crc32(anahtar) % P` eşlemesi değişir ve
  sensörün yeni olayları başka bölüme gider. Sensör içi sıra yalnız tek bölüm içinde korunduğu için geçiş anında o
  sensörün sırası korunmaz. Yük 10 katına çıkmadan (Bölüm 4.6) hesap yenilenip konu geçişi planlanmalı.

#### Üretici ayarları: `acks=all` ve idempotence

**Teslim açısından sağladığı:**
- `acks=all`: lider kaydı o anki ISR'nin tamamı alınca onaylar. Önerilen `min.insync.replicas` 2 ile onaylanmış kayıt
  en az iki kopyadadır ve bir düğüm kaybında kaybolmaz (Bölüm 6.5).
- Idempotence: üretici yeniden denemede aynı kaydı ikinci kez yazmaz ve yeniden deneme bölüm içindeki gönderim
  sırasını bozmaz (librdkafka `enable.idempotence` açıklaması).
- Kitte gözlenen (tek düğüm, tek kopya): Kafka kapsayıcısı 91,2 s durdu (`State.FinishedAt` → `State.StartedAt`).
  Kapsayıcının durmasından istemcinin konuya yeniden erişmesine kadar 106,1 s geçti; bu aralıkta üretici 5.168 kaydı
  kuyruğa aldı. Kafka yeniden erişilebilir olunca hepsi teslim edildi. Teslim hatası 0; bitiş − başlangıç ofseti =
  başarılı teslim = 14.685. Aralıktaki 27 aynı gövdeli kayıt üreticinin bilerek yaptığı 27 ikinci gönderimle aynı;
  yeniden denemeden doğan kopya görülmedi (`kanit/kirilma-deneyi-kafka.txt`). Kesinti `message.timeout.ms` (300 s) altında kaldı. Bu deney kopya kaybını
  değil, yeniden denemeyi sınıyor.
- Sağlamadığı: üreticinin ayrı, ikinci gönderimini ayıklamaz (8.4'teki 56 ve 69, 8.6'daki 26 tekrar). Onlar akış
  işinde ayıklanıyor.

**Bedeli:**
- **Onay gecikmesi:** Üretici, takipçiler kaydı kopyalayana kadar bekler. Kitte ISR tek kopya olduğu için bu bekleme
  oluşmadı ve ölçülmedi; isteğe bağlı `--acks 1` karşılaştırmasını yapmadık.
- **Bölüm başına hız:** Idempotent üretici bir bağlantıda en çok 5 yanıtsız istek tutar (librdkafka
  `max.in.flight.requests.per.connection` ≤ 5). Onay beklemesiyle birlikte bu, c<sub>üretici</sub>'yi sınırlar; c bu
  yüzden üretim ayarlarıyla ölçülmeli.
- **Erişilebilirlik:** ISR 2'nin altına inerse yazma reddedilir; üretici kaydı en çok 300 s bekletir, sonra teslim
  hatası verir (Bölüm 6.5). Dayanıklılığı erişilebilirliğe tercih ediyoruz.
- 3 kopyanın bedeli `acks` ayarından bağımsızdır: tepede 8,6 MB/s × 2 takipçi ≈ 17,2 MB/s düğümler arası kopyalama
  (ham JSON boyutuyla hesap).

**Senaryo için doğru seçim mi?** Dayanıklılık açısından evet; gecikme açısından ölçülmedi.
- **Kayıp:** Kartın %1 sınırı yalnız geç kalıp atılan, sayıma girmeyen olaylar için tanımlı. Kart, onaylanmış bir
  kaydın Kafka'da kaybolmasına ayrı bir pay ayırmıyor. Böyle bir kayıp watermark sayacında görünmez, %1 tanımının
  dışında kalır ve ölçülmez. `acks=all` ile `min.insync.replicas` 2, bir düğüm kaybında bu kaybı önlemek için seçildi.
  Geç veri kaybı kitte, 50 olay/s ile kart oranında %0,56, %30'da %1,18 ölçüldü (8.3); tepe yükte ölçülmedi.
- **Uyarı süresi:** ~12 s, kitte 50 olay/s ile watermark deneyinde Kafka kayıt zaman damgasından Spark batch
  commit'ine kadar gözlenen en büyük süre (8.4). Konu tek kopya olduğu için takipçi onayı beklenmedi; uyarının
  üretilip teslim edilmesi ve tepe yük bu süreye dahil değil. Uçtan uca 600 s hedefi ölçülmedi. Bu yüzden onay
  beklemesinin uyarı süresine etkisini bu ölçümden çıkarmıyoruz; üretim ayarlarıyla ölçülmeli.

## B.3 Delta'dan MongoDB'ye aktarım ayrıntısı (Bölüm 9.3)

`is/servis_mongo_yukle.py` iki Delta tablosunun en son sürümünü sabitleyerek okur (`versionAsOf`):
- S4'te en büyük `batch_id`'nin satırlarını alır. Complete modda her batch tam görüntüdür.
- S3'te her (sensör, pencere) için en büyük `batch_id`'li satırı alır. Update modunda aynı pencere sonraki
  batch'lerde yeniden yazılır, bu satır pencerenin son güncellemesidir.

Yazma, mongo-spark-connector ile `_id` üzerinden upsert'tir. Eski belgeler yalnız bir denetimden sonra silinir:
1. Yazmadan önce beklenen belge sayıları Delta'dan hesaplanır. Kaynak boşsa hiçbir şey yazılmaz.
2. İki koleksiyon yazılır.
3. Her koleksiyonda bu yüklemenin `yukleme_id`'sini taşıyan belgeler sayılır.
4. Sayılar beklenenle eşitse, bu iki koleksiyonda o yüklemeye ait olmayan belgeler silinir ve indeksler kurulur.
   Eşit değilse iş eski belgeleri silmeden hata verir.

Temizlik `servis` veritabanındaki bu iki koleksiyonla sınırlıdır. İki koleksiyonun yalnız bu yüklemeye ayrıldığını
ve aynı anda tek yükleme işinin çalıştığını varsayar: başka bir yazıcının belgesi de "bu yüklemeye ait olmayan"
sayılırdı. Yazma ile silme atomik değildir. Aradaki kısa sürede okuyucu eski ve yeni belgeleri birlikte görebilir. Kaynak: `s3a://islenmis/akis-deney/kafka-durdurma` (§11'deki Kafka
durdurma koşusunun çıktısı). Gerçek kök `s3a://islenmis/akis/iot` bu ölçümde boştu.

*Tablo B.4 · Delta ile MongoDB yüklemesinin karşılaştırması*

| Karşılaştırma | Delta | MongoDB |
|---|---|---|
| S3: (sensör, pencere) başına son güncelleme ↔ `anomali_pencere` (s3_anomali sürüm 16, 30.688 ham satır) | 2.993 | 2.993 |
| S4: son batch (17) sensörü ↔ `sensor_durum` (s4_sessizlik sürüm 16, 3.400 ham satır) | 200 | 200 |

2.993 anahtar, aynı koşunun Kafka'dan bağımsız yeniden hesabındaki referans sayısıyla da aynıdır
(`kanit/kirilma-deneyi-kafka.txt`). Aynı kaynağın ikinci yüklemesinde belge sayısı değişmedi (2.993 / 200). Eski
yükleme testinde iki koleksiyona eski `yukleme_id`'li birer sahte belge eklendi (2.994 / 201). Sonraki yüklemede ikisi
de silindi ve sayılar 2.993 / 200'e döndü.

Silme öncesi denetim, `servis` veritabanına dokunmadan geçici bir veritabanında sınandı (`kanit/servis-mongo.txt`
6. adım). Hata durumları depo dışındaki bir test sarmalayıcısıyla üretildi:
- **Kısmi yazma:** `sensor_durum`'a 200 yerine 199 belge yazdırıldı. İş hata verdi (2.993 / 199 ≠ 2.993 / 200).
  Sahte belgeler ve önceki yüklemenin 1 belgesi yerinde kaldı.
- **Boş kaynak:** S4 son görüntüsü boş seçildi. İş yazmadan durdu, belge sayıları değişmedi.
- **Ardından olağan yükleme:** sahte belgeler silindi, sayılar 2.993 / 200'e döndü.
