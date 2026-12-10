# 8. Akış hattı · Z8

> Sorumlu: B · Önerilen uzunluk: 3 sayfa · Ölçümlerin ayrıntısı: `kanit/akis-watermark-deneyi.txt`, `kanit/akis-gecikme-dagilimi.txt`

Bütün ölçümler tek makinede alındı: Acer Extensa 215-54G (i5-1135G7, 16 GB), Windows 11, Docker Desktop (WSL2)
8,2 GB bellek ve 8 CPU, Spark `local[*]`, sürücü belleği 1 GB. Veri: grup B231210058, şablon IoT, Kafka konusu
`sensorler`. Yerel deneyler 50 olay/s hedefiyle yürütüldü; karttaki 15.000 ölçüm/s kapasitesi bu deneyde sınanmadı.
Ön ölçümde ve kart koşusunda olayların %15'i en fazla 30 dk gecikmeli üretildi (kart oranı). İkinci koşuda geç veri
oranı %30'a çıkarıldı; en fazla gecikme yine 30 dk. Her koşu başlangıç ve bitiş ofsetleriyle sınırlandı; konudaki
eski kayıtlar ölçüme girmedi.

## 8.1 Deney düzeni

- **Konu:** `sensorler`, 3 bölüm (kitin Compose varsayılanı), tek Kafka düğümü olduğu için tek kopya. Mesaj anahtarı
  `sensor_id`: aynı sensörün olayları hep aynı bölüme düşer, sensör içi sıra korunur.
- **Üretici:** `acks=all`, idempotent üretici açık (kitin varsayılanı).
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

_(Kartın hızına göre bölüm sayısı, yeniden başlatma deneyi ve teslim garantisi eklendikçe bu bölüm tamamlanacak.)_
