# Ölçek ve eşik kararı · Z1

> Bu dersin birim kuralı: aksi yazılmadıkça onluk birimler (1 GB = 10⁹ bayt, H1 §4).
> Her sayının yanında kaynağı yazılıdır. "Hesap" = aşağıdaki formülle türetildi, ölçülmedi.

## 4.1 Girdiler

*Tablo 4.1 · Hesabın girdileri*

| Büyüklük | Değer | Kaynak |
|---|---|---|
| Ortalama hız | 15.000 olay/s | senaryo kartı (`kanit/senaryo.txt`) |
| Tepe yük | ortalamanın 4 katı → 60.000 olay/s | senaryo kartı |
| Saklama | ham veri 30 gün | senaryo kartı |
| Olay başına boyut (ham JSON) | 143,5 bayt | ölçüm: 430,7 × 10⁶ bayt (= 410,7 MiB) / 3.000.000 olay (`kanit/a6-olcum.txt`, `kanit/olcum/olcum-A.csv`) |
| JSON / Parquet (zstd) oranı | 12,3 | ölçüm: 410,7 MiB / 33,3 MiB, aynı 3 M olay (`kanit/olcum/olcum-A.csv`) |

Not: Ölçüm dosyasında boyutlar "MB" diye yazılmış ama betik 1024 × 1024 ile bölüyor (`is/a6_olcum.py`), yani birim MiB. Olay başına bayt ve oran bundan etkilenmez; yalnız birim etiketi düzeltilmeli.

## 4.2 Zarf arkası hesap

Formül (yönerge Adım 4): **olay/s × bayt × 86.400 × saklama günü**

*Tablo 4.2 · Hacim hesabı*

| | Hesap | Sonuç |
|---|---|---|
| Günlük olay | 15.000 × 86.400 | 1,30 milyar olay/gün |
| Ortalama giriş hızı | 15.000 × 143,5 B | 2,15 MB/s |
| Tepe giriş hızı | 60.000 × 143,5 B | 8,6 MB/s |
| Günlük ham JSON | 1,296 × 10⁹ × 143,5 B | **~186 GB/gün** |
| 30 günlük ham JSON | 186 GB × 30 | **~5,6 TB** |
| Günlük Parquet (zstd) | 186 GB / 12,3 | ~15 GB/gün |
| 30 günlük Parquet | 15,1 GB × 30 | **~450 GB** |

Saklama 30 gün olduğu için toplam boyut **sürekli büyümez**: her gün bir gün eklenir, bir gün silinir; ~5,6 TB'ta sabitlenir (yük artmadıkça).

## 4.3 Ortalamaya mı, tepeye mi göre planlıyoruz?

**Kafka ve akış işi: tepeye göre.**
Kapasite ortalamaya (15.000 olay/s) göre kurulursa, tepe saatinde fazladan gelen 45.000 olay/s birikir: bir saatte 45.000 × 3.600 ≈ **162 milyon olay** (hesap). Kapasite tam ortalama olduğu için bu birikim tepe saati boyunca hiç erimez, ancak yük ortalamanın altına düşen saatlerde yavaşça erir. Bu sürede uyarılar gecikir; kartın **600 saniyelik uyarı süresi** tepe saatinde tutmaz. Bu yüzden alım ve akış işleme **60.000 olay/s** (8,6 MB/s) için planlanır.

**Depolama: ortalamaya göre.**
Disk dolması günlük toplam hacme bağlıdır; tepe saatleri günlük toplamın içindedir. 186 GB/gün zaten tepe dahil ortalamadan hesaplandı.

## 4.4 Tek makine mi, dağıtık mı? (H1 §7 eşik tablosu)

*Tablo 4.3 · H1 eşik tablosuna göre karar*

| Veri | Boyut | H1 tablosunda | Karar |
|---|---|---|---|
| 30 günlük ham JSON | ~5,6 TB | "> birkaç TB" | Tek makinenin diskine sığması zor; **nesne deposu** (dağıtık depolama) |
| 30 günlük Parquet | ~450 GB | "100–500 GB: belleğe sığmaz, diske sığar, hâlâ tek makine" | Toplu sorgular **tek güçlü makinede** de çalışabilir (DuckDB / tek düğüm Spark) |
| Akış girişi (tepe) | 8,6 MB/s | — | 1 Gb/s ağın (~125 MB/s) ~%7'si; tek makine kaldırır |

Okuma süresi (H1 §5, NVMe ~5.000 MB/s varsayımı, hesap): 450 GB Parquet ≈ 90 s · 5,6 TB JSON ≈ 19 dk. Aynı JSON'u 1 Gb/s ağ üzerinden taşımak ≈ 12,4 saat.

**Karar:** Bu ölçekte işlem için küme **kapasite nedeniyle değil, hata toleransı nedeniyle** gerekli. Ham veri hacmi (5,6 TB) dağıtık bir nesne deposu ister; Parquet'e çevrilmiş veri tek makinenin sınırındadır. Ama tek Kafka düğümü ya da tek S3 düğümü çökünce bütün hat durur (bkz. Z11, `kanit/kirilma-deneyi-s3-*.txt`). Üretimde Kafka en az 3 düğüm, nesne deposu çoğaltmalı olmalıdır.

## 4.5 İlk tıkanan bileşen

**Akış işinin bellekteki durumu (olay başına maliyet ölçüldü, gerçek ölçeğe hesapla taşındı).**

Kayıp sınırı (%1) için watermark 28 dk (Bölüm 8.2). Tekrar ayıklama (`dropDuplicates` + watermark) son 28 dakikanın olaylarını bellekte tutar.

**Ölçüm.** Tepe yük deneyinde (Bölüm 11.4) aynı adımları yapan akış işi dört yük düzeyinde çalıştırıldı. Tekrar ayıklama durumunun Spark'ın bildirdiği bellek kullanımı olay başına **284–348 bayt** çıktı (`kanit/kirilma-deneyi-tepe.txt`; 8.677 ile 519.045 olay arası, dört koşu). Spark'ın bu sayacı durumun bellekteki eski sürümlerini de içerdiği için değer yaklaşıktır.

**Hesap (gerçek ölçek):**

*Tablo 4.4 · Tekrar ayıklama durumunun gerçek ölçekteki boyutu (hesap)*

| | 28 dk'daki olay | Durum belleği (284–348 B/olay) |
|---|---|---|
| Ortalama (15.000 olay/s) | 15.000 × 60 × 28 ≈ 25 milyon | **~7–9 GB** |
| Tepe (60.000 olay/s) | 60.000 × 60 × 28 ≈ 100 milyon | **~29–35 GB** |

Aynı deneyde batch işleme süresi hiçbir yük düzeyinde 1,5 s'yi aşmadı (tetikleme aralığı 10 s); işlemci ve aktarım bu ölçekte sorun değil. Kitteki Spark sürücüsünün belleği 1 GB (`spark-defaults.conf`); tek makinede ~3 milyon olaylık durum bu sınıra ulaşır. Gerçek ölçekte ilk tıkanacak yer **bellek** (H1'in 1. darboğazı).

## 4.6 Veri 10 ve 100 katına çıksaydı

*Tablo 4.5 · Veri 10 ve 100 katına çıksaydı*

| | 1× (kart) | 10× | 100× |
|---|---|---|---|
| Ortalama / tepe hız | 15 bin / 60 bin olay/s | 150 bin / 600 bin olay/s | 1,5 M / 6 M olay/s |
| Tepe giriş | 8,6 MB/s | 86 MB/s | 861 MB/s |
| 30 gün ham JSON | 5,6 TB | 56 TB | 558 TB |
| 30 gün Parquet | 450 GB | 4,5 TB | 45 TB |
| Akış durumu (tepe, ölçülen olay başı maliyetle) | ~29–35 GB | ~290–350 GB | ~2,9–3,5 TB |

**10 katında:**
- Parquet bile birkaç TB → toplu işleme için **Spark kümesi** gerekli (H1: "> birkaç TB").
- Tepe girişi 86 MB/s, 1 Gb/s ağın (~125 MB/s) sınırına yaklaşıyor → Kafka bölüm sayısı ve düğüm sayısı artmalı, 10 Gb/s ağ.
- Akış durumu belleğe sığmaz → durum diskte tutulmalı (RocksDB durum deposu), akış işi birden çok yürütücüye bölünmeli.

**100 katında:**
- 558 TB ham JSON: ham veriyi JSON yerine sıkıştırılmış ikili biçimde (ör. Avro/Parquet) saklamak ya da ham saklama süresini kısaltmak zorunlu hale gelir.
- 861 MB/s giriş tek bir ağ bağlantısını aşar → birçok Kafka düğümü, birçok bölüm.
- ~28 dk watermark'ın durum maliyeti (~3 TB) savunulamaz → watermark kısaltılıp geç gelen veri ayrı bir düzeltme hattıyla (toplu) işlenir; kayıp sınırı ile uyarı süresi çekişmesi yeniden kurulur.

## 4.7 Neyi seçmedik?

Her şeyi tek makinede tutmayı (ham JSON 5,6 TB ve hata toleransı engeller), kapasiteyi ortalamaya göre kurmayı (tepede uyarı süresi kaçar, §4.3) ve ham JSON'u hiç saklamamayı (5,6 TB → 450 GB olurdu, ama ham veri "baştan hesapla" imkânı verir ve kart 30 gün saklamayı istiyor) seçmedik.
