# Özet

> Sorumlu: C (en son yazılır) · Önerilen uzunluk: ½ sayfa
> Girecekler: iki akış + iki toplu soru, ne kurduk, en önemli üç bulgu
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.

**Sorularımız**
 
| | Tür | Soru | Neden bu soru? |
|---|---|---|---|
| S1 | Toplu (eğilim) | Bölgelerde ortalama sıcaklık günün saatine göre nasıl değişiyor? | Normal çalışmanın desenini kurar; anomali ölçümleri hariç tutulur |
| S2 | Toplu (sıralama) | Hangi sensörler anomali üretiyor, bu bir model sorunu mu? | Arızalı sensörleri bulur; boyut tablosuyla join ile model ve kurulum yılına bakar |
| S3 | Akış (eşik) | Son 10 dakikada anomali oranı eşiği aşan sensör var mı? | Arıza her gün başka saatte (Şekil 10.3); sabit kural yakalayamaz, anlık uyarı gerekir. Uyarı ≤ 600 s (kart) |
| S4 | Akış (sessizlik) | Hangi sensör sustu ya da beklenenden az veri gönderiyor? | Toplu veride sensor-153 diğerlerinden ~%35 az ölçüm gönderiyor (`analiz/sonuc/s2_sensor_anomali.csv`) |
 
S3 ve S4'ün son biçimi ve eşikleri B ile netleşecek (Bölüm 8).
