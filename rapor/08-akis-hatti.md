# 8. Akış hattı · Z8

> Sorumlu: B · Önerilen uzunluk: 3 sayfa · Ölçümlerin ayrıntısı: `kanit/akis-watermark-deneyi.txt`, `kanit/akis-gecikme-dagilimi.txt`, `kanit/akis-yeniden-baslatma.txt`

Bütün ölçümler tek makinede alındı: Acer Extensa 215-54G (i5-1135G7, 16 GB), Windows 11, Docker Desktop (WSL2)
8,2 GB bellek ve 8 CPU, Spark `local[*]`, sürücü belleği 1 GB. Veri: grup B231210058, şablon IoT, Kafka konusu
`sensorler`. Yerel deneyler 50 olay/s hedefiyle yürütüldü; karttaki 15.000 ölçüm/s ortalama hız ve 60.000 ölçüm/s
tepe yük bu deneylerde sınanmadı (bölüm sayısı hesabı: 8.7).
Ön ölçümde ve kart koşusunda olayların %15'i en fazla 30 dk gecikmeli üretildi (kart oranı). İkinci koşuda geç veri
oranı %30'a çıkarıldı; en fazla gecikme yine 30 dk. Her koşu başlangıç ve bitiş ofsetleriyle sınırlandı; konudaki
eski kayıtlar ölçüme girmedi.

## 8.1 Deney düzeni

- **Konu:** `sensorler`, 3 bölüm (kitin Compose varsayılanı), tek Kafka düğümü olduğu için tek kopya. Mesaj anahtarı
  `sensor_id`: aynı sensörün olayları hep aynı bölüme düşer, sensör içi sıra korunur.
- **Üretici:** `acks=all`, idempotent üretici açık (kitin varsayılanı); sağladığı ve bedeli 8.7'de.
- **Kafka zaman damgası:** Konu `CreateTime` kullanıyor: kaydın zaman damgası, üreticinin kayda verdiği zaman
  damgasıdır. Bir olayın gecikmesi CreateTime − `olay_zamani` olarak ölçüldü. Ek A'daki "Kafka'ya ulaşma anı"
  ifadesi düzeltilmesi gereken bir ifadedir: değer, kaydın Kafka'ya ulaştığı an değil üreticinin verdiği damgadır.
- **Akış işi** (`is/akis_watermark_deneyi.py`): 1 dk sabit pencerede sensör başına olay sayımı, watermark 28 dk,
  tetikleme 10 s, çıktı modu `update`.

## 8.2 Watermark neden 28 dakika?

**Ne yaptık?** Önce akış işi olmadan, 300 saniyelik bir üretici koşusunun kayıtlarında her olayın gecikmesini
CreateTime − `olay_zamani` olarak ölçtük (14.731 farklı olay). Geç olayların oranı %15,10; gecikmeleri p50 916,1 s, p99
1.784,5 s, en büyük 1.799,4 s, yani kartın "en fazla 30 dk" sınırına dayanıyor. Aynı kayıtlarla birkaç watermark
değeri için kaçırılacak olayları tahmin ettik (Tablo 8.1).

*Tablo 8.1 · Watermark W için tahmini kayıp, 1 dk pencere varsayımıyla (`kanit/akis-gecikme-dagilimi.txt`)*

| W | 2 dk | 10 dk | 20 dk | 28 dk | 30 dk |
|---|---|---|---|---|---|
| Tahmini sayıma girmeyen olay | %14,12 | %10,12 | %4,83 | %0,75 | %0,00 |

**Neden 28 dk?** Kart, sayıma girmeyen olayları en fazla %1 ile sınırlıyor. 28 dk, ön ölçümde test edilen adaylar
arasında tahmini kaybı %1 veya altında tutan en kısa değer. Watermark büyüdükçe iş, açık pencerelerin durumunu daha
uzun süre bellekte tutuyor (bellek tahmini: Bölüm 4.5); bu yüzden deneyde bu en kısa değeri kullandık. Tahmin bir
varsayıma dayandığı için asıl sayıyı akış işinin kendisiyle ölçtük (8.3).

## 8.3 Geç veri deneyi: kart oranı ve %30

**Ne yaptık?** Aynı akış işini iki kez, 600 saniyelik birer üretici koşusuyla çalıştırdık. Koşular arasında değişen
tek ayar üreticinin geç veri oranıydı: kart oranı %15 ve iki katı %30. Her koşu yeni bir checkpoint ile başladı; iş,
her Kafka bölümünde o koşunun son ofsetine ulaşınca durduruldu.

*Tablo 8.2 · Watermark 28 dk ile iki geç veri oranı (`kanit/akis-watermark-deneyi.txt`)*

| | %15 geç (kart) | %30 geç |
|---|---|---|
| Kafka giriş kaydı | 29.442 | 29.447 |
| Üreticinin gönderdiği olay | 29.386 | 29.378 |
| Tekrar kaydı (aynı gövde, doğrudan sayım) | 56 | 69 |
| Ölçülen geç oranı | %15,05 | %29,86 |
| Çıktıda sayılan olay | 29.277 | 29.099 |
| **Sayıma girmeyen olay** | **165 (%0,56)** | **348 (%1,18)** |
| Kart sınırı (en fazla %1) | karşılandı | **aşıldı** |

**Nasıl saydık?**
- Çıktı modu `update` olduğu için her batch yalnız değişen (pencere, sensör) satırlarını o ana kadarki toplamla
  yazıyor. Çıktıda sayılan olay = her çiftin **son** sayımlarının toplamı. Sayıma girmeyen olay = işin okuduğu
  kayıt − çıktıda sayılan olay. Henüz kapanmamış pencerelerdeki olaylar sayılmış kabul edildi, kayıp sayılmadı.
- Spark'ın kendi sayacı (`numRowsDroppedByWatermark`) 165 ve 346. İkinci koşudaki 2'lik fark, aynı batch'te aynı
  (pencere, sensör) grubuna düşen iki çift atılmış olaydan geliyor: sayaç kısmi toplamadan sonraki satırları sayıyor.
  Gruplar kanıt dosyasında; checkpoint ve Kafka kayıtlarından yeniden kuruldu.
- İlk iki batch'te watermark henüz kurulmadığı için geç olaylar atılmıyor. Bunların atılabileceği tahmin edilen
  olaylar da eklenirse kayıp %0,59 ve %1,21 olur (duyarlılık hesabı); sonuç değişmiyor.

**Sonuç:** Gerçek akış deneyinde W = 28 dk, %15 koşusunda sınırı karşıladı (%0,56; ön ölçümün tahmini %0,75), %30
koşusunda aştı (%1,18). Geç veri oranı iki katına çıkınca kayıp oranı 2,11 katına çıktı. Bu, watermark deneyi
kapsamında ölçülen bir kırılma bulgusudur (Bölüm 11).

## 8.4 Uyarı süresi: hangisinden ödün verdik?

Kart iki şey istiyor: sayıma girmeyen olaylar en fazla %1 olsun ve akış sorusunun cevabı en geç 600 saniyede
çıksın. Deneyde kullanılan 28 dk watermark ile bu ikisi çıkış moduna göre çatışıyor:

- **`append` modu** (hesap, ölçülmedi): Bir pencere, watermark pencere sonunu geçtiğinde yazılır. Olay zamanı
  düzenli ilerlerse pencere başındaki bir olay için bekleme ~1.740 s (1 dk pencere + 28 dk watermark)
  olarak hesaplanır; bu yaklaşık hesap 600 s hedefini aşar.
- **`update` modu** (bu deney): Sayım, olay geldiği batch'te güncellenir. Kafka kayıt zaman damgasından (CreateTime)
  Spark batch commit'ine kadar gözlenen en büyük süreler 11,9 s (%15) ve 12,1 s (%30); batch başına medyan ~10 s.
  Bu değerler koşudan sonra checkpoint ve Kafka kayıtlarından yeniden kuruldu. Uçtan uca 600 s hedefi henüz
  ölçülmedi.

**Deneyde kullanılan ayarlar:** kayıp sınırı için watermark 28 dk, uyarı süresi için `update` modu. Bedeli: bir
pencerenin sayımı geç olaylar geldikçe yeniden yazılıyor; çıktıyı okuyan servis deposu aynı (pencere, sensör)
anahtarını güncelleyebilmeli (Bölüm 9). Uyarının üretildiği ve teslim edildiği an henüz ölçülmedi; bu yüzden 600 s
hedefinin uçtan uca sağlandığını iddia etmiyoruz. Ölçülen süre uyarı yolunun yalnız Spark'ta sayımın güncellendiği
adıma kadarki kısmı. Geç bir olayın olay zamanından ölçülen gecikmesi ise CreateTime − `olay_zamani` farkını da
içerir (30 dk'ya kadar); bu kısım akış işinin denetiminde değil.

**Tekrarlar:** Aynı Kafka mesaj gövdesine göre 56 ve 69 tekrar kaydı sayıldı. Deney sorgusu bu tekrarları
ayıklamadı. Kafka giriş kaydı = gönderilen + tekrar eşitliği iki koşuda da tam tuttu. Üretici bu olayları ikinci,
ayrı bir gönderimle yazdığı için idempotent üretici onları ayıklamaz.

## 8.5 Yeniden başlatma: iş çökünce kaldığı yerden devam ediyor mu?

**Ne yaptık?** Teslim edilen akış işini (`is/akis_iskelet.py`) Delta çıktısıyla çalıştırdık. Akış işi iki sorgudan oluşuyor: S3
anomali (10 dk kayan pencere, 1 dk kaydırma) ve S4 sessiz sensör. Tetikleme 10 s ve her sorgunun kendi checkpoint'i
var. Her batch `foreachBatch` içinde Delta tablosuna eklenir (append); yazıma `txnAppId` = tablo yolu ve `txnVersion`
= batch_id verilir. Üretici 300 s boyunca 50 olay/s hedefiyle çalıştırıldı. Geç veriyi kapattık (`--gec-orani 0`),
çünkü bu deneyde watermark kaybını değil, yeniden başlatmanın kayıt kaybettirip kaybettirmediğini ve iki kez yazdırıp
yazdırmadığını ölçüyoruz. Üretici başladıktan yaklaşık 2 dk sonra sürücü JVM'ini `kill -9` ile öldürdük, yani iş temiz
kapanmadı. 60 s bekleyip işi aynı komutla yeniden başlattık. Komutlar ve saatler kanıt dosyasında.

Spark bir batch'e başlarken o batch'in okuyacağı ofset aralığını checkpoint'te `offsets/N` dosyasına yazar. Batch
işlenip çıktı yazıldıktan sonra `commits/N` dosyasını yazar. Bu yüzden `offsets/N` dosyası olup `commits/N` dosyası
olmayan batch yarım kalmış demektir.

*Tablo 8.3 · Durdurma anı ve yeniden başlatma (`kanit/akis-yeniden-baslatma.txt`)*

| | s3_anomali | s4_sessizlik |
|---|---|---|
| Durdurmada checkpoint `offsets/` | 0…13 | 0…13 |
| Durdurmada checkpoint `commits/` (son) | 12 | 12 |
| Durdurmada Delta'daki en büyük txn (batch_id) | 12 | 12 |
| `offsets/13` yeniden başlatmadan sonra | içerik aynı, yeniden yazılmadı | içerik aynı, yeniden yazılmadı |
| `commits/13` | 05:41:32 UTC | 05:41:32 UTC |
| txn 13'ü taşıyan Delta commit'i (deney sonu) | 1 | 1 |
| Deney sonu `offsets/` | 0…23, ardışık | 0…23, ardışık |
| Batch'lerin okuduğu kayıt / Kafka aralığı | 14.724 / 14.724 | 14.724 / 14.724 |
| Birden çok Delta commit'inde görünen batch_id | 0 | 0 |
| Kayıt okuyup Delta'ya yazılmayan batch | 0 | 0 |

Delta'ya hiç yazılmayan batch'ler (s3: 0 ve 23, s4: 0) Kafka'dan kayıt okumamıştı; iş boş sonucu yazmaz. Hiçbir
batch'te bir bölümün ofseti geri gitmedi. Son batch'in bitiş ofseti her bölümde deneyin bitiş ofsetine eşit.

**Sonuçlar doğru mu?** Kafka aralığındaki kayıtları akış işinden bağımsız olarak doğrudan okuyup yeniden hesapladık:
- Kayıt akışı: 14.724 Kafka kaydından `sensor_id` veya `olay_zamani` geçersiz olan 7 kayıt elendi. Kalan 14.717
  kayıttan 26 tekrar (aynı gövdeyle gelen kayıt) ayıklanınca 14.691 tekil olay kaldı.
- En büyük olay zamanından 28 dk daha eski tekil olay yok; bu deneyde watermark hiçbir olayı atmadı.
- **S3:** `update` modu yüzünden tabloda 39.725 satır var ama farklı (pencere, sensör) anahtarı 2.959. Her anahtar
  için en büyük batch_id'li satırı aldık. Bu son değerler yeniden hesapla tam uyuşuyor: eksik 0, fazla 0, sayımı
  farklı 0. Σ olay 146.910 = 14.691 × 10 (kayan pencerede her olay 10 pencerede sayılır); Σ anomali 410 = 410.
- **S4:** Son batch'te (23) 200 sensörün hepsi var. Sensör başına son olay zamanı ve son Kafka zamanı yeniden hesaptan
  farklı olan sensör yok.

**Sonuç:** `kill -9` sonrasında iş checkpoint'ten devam etti. Yarım kalan batch 13'ü, `offsets/13`'te kayıtlı aralığın
aynısıyla yeniden işledi ve Delta'ya bir kez yazdı. Tamamlanan batch'lerin ofset zinciri deney aralığının tamamını
kapsadı. İki sorgunun son değerleri bağımsız hesapla aynı. Yeniden başlatma komutundan batch 13'ün tamamlanmasına
(`commits/13`) kadar yaklaşık 36 s geçti (spark-submit açılışı dahil).

## 8.6 Teslim garantisi: neyi doğruladık, neyi doğrulamadık?

**Bu deneyde doğrulanan:**
- **Kaynak (Kafka → Spark):** Ofsetler checkpoint'te tutuluyor. İş yeniden başlayınca tamamlanmış son batch'ten (12)
  sonra devam etti. Tamamlanan batch'lerin ofset zinciri deney aralığının tamamını kapsadı. Yarım kalan batch 13 aynı
  ofset aralığıyla yeniden işlendi ve Delta'ya bir kez yazıldı.
- **Yazım (Spark → Delta):** Durdurma anında yarım batch Delta'ya henüz yazılmamıştı. Deney sonunda hiçbir batch_id
  birden çok commit'te yok.
- **Durum:** S3'ün pencere durumu checkpoint'ten geri yüklendi; son değerler bağımsız hesapla aynı.

**Bu deneyde sınanmayan:** Delta'ya önceden yazılmış bir batch'in ikinci yazımının engellenmesi bu koşuda sınanmadı.
Bu durum, bir batch Delta'ya yazıldıktan sonra ama `commits/N` yazılmadan önce gelen bir çökmede ortaya çıkar: batch
yeniden çalışır ve aynı sonuç Delta'ya ikinci kez gelir. `txnAppId`/`txnVersion` seçeneklerini bu durumda Delta'nın
ikinci yazmayı atlaması için verdik (Delta Lake belgelerinde `foreachBatch` için önerilen idempotent yazma yöntemi).
Ama deneydeki çökme bu ana denk gelmedi. Batch 13'ün bir kez yazılması bu mekanizmayı kanıtlamaz: batch daha önce
yazılmamıştı, txn seçenekleri olmasa da sonuç aynı olurdu.

**İddiamız:** Bu deney koşullarında, yani tek makinede, tek bir sürücü çökmesinde ve batch Delta'ya yazılmadan önceki
bir anda, kayıt kaybı ve çift yazım görmedik. Uçtan uca "tam bir kez" teslim garantisi iddia etmiyoruz; yazılmış bir
batch'in yeniden çalıştığı durum sınanana kadar bu açık kalıyor. Kafka düğümünün durması da bu deneyin kapsamında
değil (Bölüm 11).

**Garantinin dışında kalanlar:**
- **Üretici tekrarları:** Aralıktaki 26 tekrar, üreticinin ayrı gönderimleri olduğu için Kafka'da ayrı kayıtlar.
  Bunları ne checkpoint ne txn yakalar. S3 bunları 6 alanla ayıklıyor ve çıktı tekil sayıyla uyuştu. S4 sensör başına
  en büyük zamanı aldığı için tekrarlardan etkilenmiyor.
- **Okuyucu tarafı:** S3 tablosunda aynı anahtar birden çok batch'te güncellenmiş satır olarak duruyor (39.725 satır /
  2.959 anahtar). Tabloyu okuyan servis, anahtar başına en büyük batch_id'li satırı almalı ya da anahtara göre
  güncellemeli (8.4, Bölüm 9).

## 8.7 Konu tasarımı: üretimde kaç bölüm?

**Hedef:** tepe yük, 60.000 olay/s ≈ 8,6 MB/s ham JSON (Bölüm 4.3). **Formül:** P ≥ ⌈ T<sub>tepe</sub> × s<sub>P</sub> / c ⌉; s<sub>P</sub> = en dolu ÷ ortalama bölüm yükü (anahtar `sensor_id`), c = tek bölümün üretici ve tüketici tarafında taşıyabildiği hız. **c ölçülmedi:** kitte hiçbir koşu bir bölümü doyurmadı (en yüksek denenen yük 2.935 olay/s, birikme 0; Bölüm 11.4).

**Başlangıç adayı: 8 bölüm.** 200 sensör anahtarını `crc32(anahtar) % P` ile dağıtınca 8 bölüm adaylar arasında en dengeli (s<sub>8</sub> = 1,06; 9 bölümde 1,28, 12'de 1,39). Tepede en dolu bölüm ~7.963 olay/s (~1,14 MB/s) taşır. Koşul: c ≥ 7.963 olay/s; üretim kümesinde önce tek bölüm kapasitesi, sonra 8 bölüm birlikte 60.000 olay/s ile ölçülerek kesinleşir. Kafka'da bölüm sayısı azaltılamaz, artırınca sensör–bölüm eşlemesi değişir; yük 10 katına çıkmadan hesap yenilenmeli.

**Üretici ayarları (`acks=all` + idempotence).** Sağladığı: önerilen `min.insync.replicas=2` ile onaylanmış kayıt en az iki kopyadadır; yeniden denemede kopya oluşmaz ve bölüm içi sıra korunur. Kitte Kafka 106 s durunca 5.168 kayıt tamponda bekledi, teslim hatası 0 (Bölüm 11.5). Sağlamadığı: üreticinin ayrı ikinci gönderimini ayıklamaz (akış işi ayıklıyor). Bedeli: takipçi onayı gecikmesi (kitte tek kopya olduğu için ölçülmedi), bölüm başına hızın sınırlanması ve ISR 2'nin altına inince yazmanın reddedilmesi. Dayanıklılığı erişilebilirliğe tercih ediyoruz (Bölüm 6.5).

Hesap tabloları, aday P'lerin karşılaştırması, varsayımlar ve ayarların ayrıntısı: **Ek B.2**.
