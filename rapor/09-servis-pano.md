# Servis deposu ve pano · Z6, Z9

> Sorumlu: B · Önerilen uzunluk: 2 sayfa
> Girecekler: erişim deseni tablosu (sorgu, sıklık, p99); depo seçimi, veri modeli, shard anahtarı riski; pano: ne gösteriyor, ne sıklıkla, veriyi nereden alıyor
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.

Servis deposu ölçümlerinin ayrıntısı: `kanit/servis-mongo.txt`; özet satırlar `kanit/olcum/olcum-B.csv` (Z6). Kod:
`is/servis_mongo_yukle.py` (Delta → MongoDB), `is/servis_sorgular.py` (erişim desenleri, gecikme ölçümü, pano
çıktısı). Ölçümler §8 ile aynı makinede alındı: Acer Extensa 215-54G (i5-1135G7, 16 GB), Windows 11, Docker Desktop
(WSL2) 8,2 GB bellek ve 8 CPU; MongoDB 7.0 tek düğüm (`docker compose --profile servis up -d mongo`).

## 9.1 Erişim desenleri ve depo seçimi (Z6)

Servis deposunda akış hattının iki sorusunun (S3 anomali oranı, S4 sessiz sensör) güncel cevapları tutulur. Senaryo
kartındaki sınır: servis sorgusu p99 en fazla 50 ms (`kanit/senaryo.txt`).

| # | Sorgu | Kim, ne sıklıkla | Koleksiyon ve indeks | p99 sınırı | Ölçülen p99 |
|---|---|---|---|---|---|
| A | Tek sensörün güncel durumu (sessiz mi, son tam penceredeki oran ve eşik) | Operatör, sensör seçtiğinde | `sensor_durum`, `_id` | 50 ms | 1,211 ms |
| B | Alarmdaki sensörler: sessiz ya da son tam pencerede eşiği aşmış | Pano, her yenilemede (Z9) | `sensor_durum`, `{sessiz: 1}` ve `{son_pencere.esik_asildi: 1}` | 50 ms | 1,102 ms |
| C | Bir sensörün en yeni 60 penceresi: `sensor_id` eşitliği, `pencere_baslangic`'a göre azalan sıra, en çok 60 belge | Pano grafiği, sensör seçildiğinde | `anomali_pencere`, `{sensor_id: 1, pencere_baslangic: -1}` | 50 ms | 1,289 ms |

**Neden MongoDB?** Seçim erişim desenlerine dayanır:
- A, bir anahtarla yapılan nokta okumasıdır.
- B, iki bayrak alanında yapılan filtredir.
- C, bir sensörün en yeni belgelerini sıralı ve sınırlı olarak okur.
- Sonuç kümeleri küçüktür: bir çağrıda 1 ile 60 belge arası.

Bu desenler, anahtar ve ikincil indeksle doğrudan okunabilen bir depoya uyar. MongoDB kitte hazırdır. Belge modeli,
sensör durumunu ve son penceresini tek belgede tutmaya uygundur. `_id` ve iki ikincil indeks A, B ve C'yi karşılar.
Plan çıktıları bunu doğruluyor: A IDHACK, B iki IXSCAN'in birleşimi, C bileşik indeksten IXSCAN kullanıyor.
Ölçülen p99 değerleri bu yerel koşulda 1,102–1,289 ms (§9.4), kartın 50 ms sınırının altında. Metin araması
gerekmediği için Elasticsearch seçilmedi.

## 9.2 Veri modeli

- **`sensor_durum`** (200 belge): `_id = sensor_id`. Alanlar S4'ün son batch'inden gelir (son olay zamanı,
  `geride_sn`, `sessiz`). O sensörün son tam S3 penceresi `son_pencere` alt belgesine **gömülüdür**. Böylece A ve B
  join yapmadan tek belgeden cevaplanır. Son tam pencere, bitişi S4'ün referans olay zamanını geçmeyen en geç
  penceredir. Daha geç başlayan pencereler yalnız birkaç dakikalık veri içerdiği için oranları alarm için erkendir.
- **`anomali_pencere`**: `_id = "<sensor_id>|<pencere_baslangic>"`. Bir sensörün pencereleri zamanla sınırsız
  büyüdüğü için `sensor_durum` içine gömülmedi, ayrı koleksiyonda tutuldu. Bağlantı `sensor_id` alanıyla kurulur
  (**referans**).
- Her belgede kaynak bilgisi tutulur: Delta kökü, iki tablonun okunan sürümü, S4 batch numarası ve `yukleme_id`.

## 9.3 Delta'dan MongoDB'ye aktarım ve tutarlılık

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

## 9.4 Sorgu gecikmesi

**Yöntem:** `is/servis_sorgular.py olc`, araçlar kapsayıcısından pymongo ile çalıştı. Her desen için 100 ısınma
çağrısı ve 2.000 ölçülen çağrı yapıldı. Sensörler sabit tohumla (461) rastgele seçildi. Süre istemcide, sorgunun
gönderilmesinden sonucun tamamının alınmasına kadar ölçüldü (ağ gidiş-dönüşü ve BSON çözümü dahil).

| Desen | p50 | p95 | p99 | En büyük | Dönen belge / çağrı | Plan (`explain`) |
|---|---|---|---|---|---|---|
| A | 0,313 ms | 0,793 ms | 1,211 ms | 1,908 ms | 1 | IDHACK, 1 belge incelendi |
| B | 0,520 ms | 0,822 ms | 1,102 ms | 2,569 ms | 1 | OR(IXSCAN `sessiz_1`, IXSCAN `son_pencere.esik_asildi_1`), 1 belge incelendi |
| C | 0,584 ms | 0,985 ms | 1,289 ms | 2,005 ms | 10–15 | IXSCAN `sensor_id_1_pencere_baslangic_-1`, 15 belge incelendi, 15 döndü |

Bu yerel koşulda üç desenin p99'u da 50 ms sınırının altındadır. Sınırlar:
- **B, kalabalık bir alarm listesini kapsamaz.** Liste bu veride tek belgeydi (`sensor-029`, sessiz). Eşiği aşan
  sensör yoktu. Ölçüm, çok sayıda ya da eşik kaynaklı alarm döndüren bir B sorgusunun performansını kapsamaz.
- **C, 60 pencerelik bir sonucu kapsamaz.** Koşu yaklaşık 6 dk sürdüğü için sensör başına 10–15 pencere vardı.
  60 pencerelik sonuç ölçülmedi.
- **Tek istemci ardışık sorgu attı.** Eş zamanlı istemci, tepe yük (kart: ortalamanın 4 katı) ve yükleme sırasında
  okuma ölçülmedi. Veri küçüktür (2.993 + 200 belge) ve bellekte durur. Sonuç yalnız bu makine ve bu veri hacmi için
  geçerlidir. Karttaki gerçek ölçekte 50 ms hedefinin tutup tutmadığını göstermez.

## 9.5 Shard anahtarı ve monoton anahtar riski

Kitte MongoDB tek düğümdür. **Replica set ve sharding kurulmadı.** Aşağıdaki öneri ölçülmedi.

- **`anomali_pencere`: aralıklı bileşik anahtar `{sensor_id: 1, pencere_baslangic: 1}`.** C sorgusu `sensor_id`
  eşitliğiyle filtreler, `pencere_baslangic`'a göre azalan sıralar ve en çok 60 belge döndürür. Açık bir zaman
  aralığı filtresi kullanmaz. Filtre shard anahtarının önekini içerdiği için router yalnız o `sensor_id` önekini
  içeren chunk aralıklarına gider, bütün shard'lara dağıtılan bir sorgu gerekmez. Her dakika 200 sensörün pencereleri farklı `sensor_id`
  öneklerine yazılır. İkinci bileşen, aynı sensörün belgelerinin zaman içinde bölünebilmesine izin verir. Bu
  öneklerin shard'lara ne kadar dengeli dağılacağı, verinin ve dengeleyicinin davranışına bağlıdır. Burada
  ölçülmedi.
- **`sensor_durum`:** 200 belgedir, shard edilmesi gerekmez. Gerekseydi A'nın nokta okuması için hashed `sensor_id`
  düşünülürdü.
- **Monoton anahtar riski:** Anahtar `pencere_baslangic`, `yazilma_zamani` ya da ObjectId olsaydı:
  - her yeni belge anahtar uzayının en sonuna, yani tek bir chunk'a düşerdi,
  - bütün yazılar o chunk'ı tutan shard'da toplanırdı (sıcak shard),
  - o chunk sürekli bölünür ve taşınırdı,
  - pano "son pencereler" okumalarını da aynı yere yığardı.
  - Zamanı hash'lemek yazıları dağıtır. Ama `sensor_id` anahtarda olmadığı için C bütün shard'lara giden bir
    sorguya döner.
- **Önerilen anahtarda kalan risk:** `pencere_baslangic` her sensörün içinde yine monoton artar. Bir sensörün yeni
  belgeleri hep o sensörün son aralığına yazılır. `sensor_id` kardinalitesi düşüktür (kitte 200). Bu nedenle tek bir
  önekin çok büyümesi ya da yazıların birkaç aralıkta toplanması olasılığı vardır. Bu kurulumda sınanmadı.

