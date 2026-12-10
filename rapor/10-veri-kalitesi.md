# Veri kalitesi ve bulgular · Z10

> Sorumlu: C (A: kirli veri sayıları + iki grafik) · Önerilen uzunluk: 2 sayfa
> Girecekler: KVKK notu; kirli veri tablosu (kaç kayıt, hangi kusur, ne yaptık); iki grafik + bulgu cümleleri
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.

## KVKK notu
 
**Ne yaptık?** Veri sözlüğündeki her alanı (Ek A) kişiyi tanımlayıp tanımlamadığına göre inceledik. Olaylarda ve sensör tablosunda ad, IP adresi, cihaz sahibi gibi kişiye bağlanabilen bir alan yoktur: ölçümler makinelere aittir, konum yalnız bölge düzeyindedir (7 bölge). Bu yüzden veriyi maskelemeden işledik ve sakladık.
 
**Neden yeterli değil, ne zaman değişir?** Kişisel veri olup olmadığı alanın kendisine değil, neyle birleştirilebildiğine bağlıdır. Sensörler bir evin içine ya da bir çalışanın üzerine takılı olsaydı, `sensor_id` + konum + zaman birlikte bir kişinin nerede, ne zaman bulunduğunu dolaylı olarak gösterebilirdi. O durumda:
- sensör ↔ kişi/adres eşleşmesini ayrı, erişimi kısıtlı bir tabloda tutardık;
- analiz tablolarında konumu bölge düzeyinde bırakır, daha ince konum tutmazdık;
- ham veriyi kartın gerektirdiği 30 günden uzun saklamazdık (saklama sınırlaması).
 
---
## A'nın kısmı · kirli veri kararı ve grafikler (taslak, 2026-12-10)

### Kirli veri: ne yaptık, neden?

Kusurları iki aşamada saydık. "Ham" sütunu üreticinin yazdığı bütün satırlar, tekrarlar dahil. "Tekrar sonrası"
sütunu birebir tekrarlar atıldıktan sonrası. İki sayı arasındaki fark, kendisi de iki kez yazılmış kirli satırlar.

*Tablo 10.x · Kirli veri ve kararlar (`kanit/kirli-veri.csv`, `kanit/a8-toplu.txt`)*

| Kusur | Ham | Tekrar sonrası | Ne yaptık? |
|---|---|---|---|
| Birebir tekrar eden satır | 6.003 | 0 | Fazla kopya atıldı |
| `sensor_id` eksik ya da boş | 1.229 | 1.227 | Karantina tablosuna alındı (`s3://islenmis/iot_karantina/`) |
| `bolge` eksik ya da boş | 1.192 | 1.190 | Sensör tablosundaki bölgeyle düzeltildi |
| `sicaklik` eksik ya da boş | 1.208 | 1.206 | Tutuldu; yalnız sıcaklık ortalamasına girmiyor |
| `nem` eksik ya da boş | 1.151 | 1.150 | Tutuldu |
| `titresim` eksik ya da boş | 1.132 | 1.129 | Tutuldu; anomali oranının paydasına girmiyor |

3.000.000 ham satırdan 2.992.770 temiz satır kaldı. Ayrıştırılamayan (bozuk) satır yok. Ham veride 2.969 satırda
alan hiç yok, 2.943 satırda alan var ama değeri boş (null). Toplam 5.912 kusurlu satır, %0,197
(`kanit/a6-olcum.txt`). Spark okurken ikisi de boş değer oluyor, bu yüzden tablo ikisini birlikte sayıyor.

**Neden böyle?**
- *Tekrar:* Üretici aynı olayı bilerek ikinci kez yazıyor; bırakırsak sayımlar şişer. Tekrarı birebir satır
  karşılaştırmasıyla ayıklıyoruz. (sensor_id, olay_zamani) anahtarı kullansaydık, aynı milisaniyeye düşen 5 gerçek,
  farklı ölçüm de silinirdi (`kanit/a8-denetim.txt`). Akış hattının da aynı tanımı kullanması gerekiyor (Bölüm 8), yoksa iki hattın sayıları tutmaz.
- *sensor_id yok:* Ölçüm hiçbir sensöre, bölgeye ya da modele bağlanamıyor, hiçbir soruya giremez. Silmek yerine
  karantinaya aldık: sayısı izlenebilir, nedeni sonradan incelenebilir. Kayıp %0,04.
- *bolge yok:* Sensörler yer değiştirmiyor ve bölge sensör tablosunda var. Varsayımı sınadık: bölgesi dolu
  satırların hiçbirinde veri ile tablo çelişmiyor (0 çelişki). Düzeltme güvenli.
- *Ölçüm boş:* Satırın öteki ölçümleri sağlam. Satırı atarsak sağlam bilgiyi de atarız. Ortalamaları boş değerlerle
  doldurmadık, çünkü uydurma değer anomali sayımını bozardı.

### Grafikler (toplu sorular, Bölüm 7.2)

Grafikleri toplu işin sonuç tablolarından çizdik (`analiz/sonuc/*.csv` → `analiz/grafikler.py`).

![Şekil 10.1](../analiz/grafik-1-bolge-saat.png)

**Şekil 10.1 · Bölge × Türkiye saati ortalama sıcaklık (S1).** Bulgu: Yedi bölgenin hepsinde sıcaklık 15.00'te
tepe, 03.00'te dip yapıyor ve gün içi fark her bölgede 8,0 °C. Bölgeler yalnız sıcaklık düzeyinde ayrışıyor.

![Şekil 10.2](../analiz/grafik-2-sensor-anomali.png)

**Şekil 10.2 · Sensör başına anomali oranı, modele göre (S2).** Bulgu: 200 sensörün 10'u (sensor-146…155, hepsi
TX-200) %2,27–2,52 ile öbürlerinden kopuk; öteki 190 sensör %0,18–0,43 arasında. Aynı modelin öteki 12 sensörü
normal (%0,32), yani sorun modelde değil, belirli bir sensör grubunda.

![Şekil 10.3](../analiz/grafik-3-arizali-gun-saat.png)

**Şekil 10.3 · Arızalı 10 sensörün anomalileri, gün × saat (S2'nin zaman deseni).** Bulgu: Arızalı sensörlerin
günlük anomalilerinin ortalama %87,7'si tek bir saatte toplanıyor. Bu saat günden güne değişiyor (30 günde 17 farklı
saat), dolayısıyla sabit saatli bir bakım kuralı işe yaramaz; arızayı akış hattında anlık yakalamak gerekir.
