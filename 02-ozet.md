# Özet

## Ne kurduk?

200 sensörlük bir ağın ölçümleri için uçtan uca bir hat kurduk (Bölüm 3). Olaylar Kafka'ya (3 bölüm, anahtar `sensor_id`) gelir. **Akış hattı** Spark Structured Streaming ile iki soruyu 10 s'de bir cevaplar (watermark 28 dk, çıktı Delta), sonuçlar MongoDB'ye yüklenir ve bir panoda gösterilir. **Toplu hat** 30 günlük ham JSON'u (3 milyon olay) temizler, Parquet'e (zstd) çevirir, sensör tablosuyla birleştirir ve iki geçmiş soruyu cevaplar; çıktı Delta tablosunda tutulur. Her karar senaryo kartındaki koşullara (Kapak) ve bir ölçüme ya da hesaba dayanır; ölçümler `kanit/olcumler.csv` dosyasındadır.

## Sorularımız

*Tablo 2.1 · İki toplu ve iki akış sorusu*

| | Tür | Soru | Neden bu soru? |
|---|---|---|---|
| S1 | Toplu (eğilim) | Bölgelerde ortalama sıcaklık günün saatine göre nasıl değişiyor? | Normal çalışmanın desenini kurar; anomali ölçümleri hariç tutulur |
| S2 | Toplu (sıralama) | Hangi sensörler anomali üretiyor, bu bir model sorunu mu? | Arızalı sensörleri bulur; sensör tablosuyla join ile model ve kurulum yılına bakar |
| S3 | Akış (eşik) | Son 10 dakikada anomali oranı %10'u aşan sensör var mı? (10 dk kayan pencere, en az 30 ölçüm) | Arızanın saati günden güne değişiyor (30 günde 17 farklı saat, Şekil 10.3); sabit bir kural yakalayamaz, anlık uyarı gerekir. Kart: uyarı ≤ 600 s |
| S4 | Akış (sessizlik) | Hangi sensör sustu? (son 120 s'de ölçüm yok ya da hiç görülmedi) | Susan sensör hiç olay üretmez; bunu ancak beklenen sensör listesiyle karşılaştıran canlı bir sorgu görür |

## En önemli üç bulgu

1. **Arıza belirli sensörlerde, model sorunu değil ve saati günden güne değişiyor.** 10 sensörün (sensor-146 … 155) ölçümlerinin %2,27–2,52'si anomali, öteki 190 sensörde %0,18–0,43. Onunun da modeli TX-200, ama kalan 12 TX-200'ün oranı (%0,32) öteki modellerle aynı. Arızalı sensörlerin günlük anomalilerinin %87,7'si tek saatte toplanıyor ve bu saat günden güne değişiyor (30 günde 17 farklı saat); bu yüzden arıza ancak akış hattında, olurken yakalanabilir (Bölüm 7, 10).
2. **Kayıp sınırı ile uyarı süresi çekişiyor; watermark 28 dk + `update` modu ikisini birlikte karşıladı, ama payı az.** Geç olayların gecikmesi 30 dk'ya kadar çıkıyor; kayıp %1'in altında kalsın diye watermark 28 dk seçildi. `update` modu sayesinde sonuç pencere kapanmayı beklemeden ~12 s'de yazıldı. Kart oranında kayıp %0,56 oldu; geç veri %30'a çıkınca %1,18 ile sınır aşıldı (Bölüm 8.2–8.4, 11.3).
3. **Sistem hızdan değil bellekten ve tek düğümlerden kırılır.** Yük 60 katına çıkınca bile batch süresi 1,5 s'yi aşmadı; büyüyen tek şey tekrar ayıklama durumuydu (olay başına 284–348 B, tepe yükte ~29–35 GB, hesap). Kafka durunca akış işi düştü ve kendiliğinden dönmedi, ama checkpoint sayesinde veri kaybolmadı; S3 kısa süre durunca toplu iş hata vermeden 5 kat yavaşladı (Bölüm 4.5, 11).
