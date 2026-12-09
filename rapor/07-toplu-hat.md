# Toplu hat · Z5

> Sorumlu: A · Önerilen uzunluk: 3 sayfa
> Girecekler: temizleme → boyut tablosuyla join → toplulaştırma → yazma; explain() yorumu (her Exchange, PushedFilters, join stratejisi); Spark UI; ölçümlü performans kararı (≥3 çalıştırma, önce/sonra ortalama)
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.


## Taslak paragraflar (A, 2026-12-09 · gerekçe ve sayılar: kararlar-A.md Karar 7–8)

**Performans kararı: broadcast join.** S2 her ölçümü 200 satırlık sensör tablosuyla join eder. Küçük tablo her göreve kopyalanınca (broadcast hash join) 3 milyon satırlık olay tablosu hiç karıştırılmaz. Planda tek büyük shuffle yok: yalnız `groupBy` ve `orderBy` için iki küçük Exchange var, ilki ön-toplama sayesinde ~1.600 ara satır taşıyor (`kanit/explain-1.txt`). Karşılaştırma için sort-merge join'i zorladık (`autoBroadcastJoinThreshold = -1`, ipucu yok). Bu planda olay tablosu da `sensor_id`'ye göre karıştırılıyor (`kanit/explain-2-sortmerge.txt`). Isınma turundan sonra 5 tur ölçtük, iki yöntemin sırası her turda değişti: broadcast ortalama 0,52 s, sort-merge 1,42 s; sort-merge 2,76 kat uzun ve beş turun hepsinde yavaş (`kanit/a8-performans.txt`). Kodda broadcast'i açık ipucuyla istiyoruz. Spark bu tabloyu kendi eşiğiyle de broadcast ediyordu; ipucu kararı tahmine bırakmıyor. Sensör tablosu 100 kat ölçekte bile birkaç MB kalır. **Sınır:** tek makinede shuffle ağdan geçmiyor. Gerçek bir kümede sort-merge'ün bedeli ölçtüğümüzden büyük olur.
