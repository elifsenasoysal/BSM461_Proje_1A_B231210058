# Depolama · Z2, Z4, Z7

> Sorumlu: A · Önerilen uzunluk: 3 sayfa
> Girecekler: JSON → Parquet boyut ve sorgu süresi; snappy/zstd/gzip; S3 dizin düzeni ve dosya sayısı; küçük dosya; Delta: iki sürüm, zaman yolculuğu, yarıda kesme deneyi (çıplak Parquet ile karşılaştırma)
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.


## Taslak paragraflar (A, 2026-12-09 · gerekçe ve sayılar: kararlar-A.md Karar 2–4)

**Dosya düzeni ve hedef dosya boyutu.** İşlenmiş veri `s3a://islenmis/iot/tarih=YYYY-MM-DD/` altında, günü UTC'ye göre bölümlenmiş Parquet (zstd) olarak tutulur. İskeletin yazdığı düzen günde 8, toplam 240 dosya ve dosya başına 0,19 MB üretiyordu. Yazmadan önce `repartition("tarih")` ile her günü tek dosyaya indirdik: 30 dosya, ortalama 1,11 MB. Klasör listeleme 108 ms'den 30 ms'ye indi; ölçüm ters sırayla tekrarlandığında da 135 → 35 ms (`kanit/a6-duzen.txt`, `kanit/a6-duzen-ters.txt`). Kuralımız "günde bir dosya" değil, **dosya başına ~128–512 MB** hedefidir. Bu veride bir günlük Parquet yalnız 1,1 MB olduğu için kural günde tek dosyaya denk geliyor. Senaryo ölçeğinde (15.000 olay/s) günde ~15 GB Parquet oluşur; aynı kural günde ~60 dosya demektir ve parça sayısı veri boyutundan hesaplanmalıdır (Z1 ile bağlantı: bölüm 3).

**Gün sınırı neden UTC?** Olay zamanları UTC geliyor; UTC'de yaz saati yok ve her bileşende aynı anlama geliyor. Bedeli şu: satırların %12,5'i Türkiye gününe göre başka bir tarih klasörüne düşüyor (Türkiye günü UTC 21.00'de başlar) (`kanit/a8-denetim.txt`). Türkiye gününe göre bir rapor iki klasör okur. Bunu kabul ettik; saat düzeyindeki sorularda yerel saate ayrıca çeviriyoruz.

**Tablo biçimi: Delta (Z7, kararlar-A.md Karar 9).** Toplu çıktı `s3a://tablolar/iot` Delta tablosunda. Sürüm 0'da ilk 29 gün var (overwrite, 2.893.016 satır). Sürüm 1'de yeni gün eklendi (append, 99.754 satır). `versionAsOf 0` hâlâ 29 günü, `versionAsOf 1` ise 30 günü veriyor (`kanit/a10-delta.txt`). Yarıda kesme deneyinde toplu işin bütün tabloyu baştan yazan sürümünü, dosyalar yazılırken Ctrl+C sinyaliyle kestik. Delta tablosu iki denemede de 1. sürümde ve 2.992.770 satırda kaldı. Kesilen işin yazdığı dosyalar klasörde, ama işlem günlüğüne girmedikleri için okunmuyorlar (`kanit/a10-kesme-delta*.txt`). Aynı deneyi çıplak Parquet klasöründe yapınca iki sonuç gördük. İş dosyalar geçici klasördeyken kesildiğinde eski veri silinmişti, klasör okunamadı. Dosyalar son yerine taşınırken kesildiğinde Spark klasörü hatasız okudu ama 30 günün yalnız 20'sini getirdi: 2.992.770 yerine 1.995.099 satır (`kanit/a10-kesme-parquet*.txt`). Tablo biçimi olmasaydı yaşayacağımız hata ikincisi: sorgular çalışmaya devam eder, sonuçlar sessizce yanlış olur.
