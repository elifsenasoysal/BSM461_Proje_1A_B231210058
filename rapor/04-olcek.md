# Ölçek ve eşik kararı · Z1

> Sorumlu: C · Bu dersin birim kuralı: aksi yazılmadıkça onluk birimler (1 GB = 10⁹ bayt, H1 §4).
> Her sayının yanında kaynağı yazılıdır. "Hesap" = aşağıdaki formülle türetildi, ölçülmedi.

## 4.1 Girdiler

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

| Veri | Boyut | H1 tablosunda | Karar |
|---|---|---|---|
| 30 günlük ham JSON | ~5,6 TB | "> birkaç TB" | Tek makinenin diskine sığması zor; **nesne deposu** (dağıtık depolama) |
| 30 günlük Parquet | ~450 GB | "100–500 GB: belleğe sığmaz, diske sığar, hâlâ tek makine" | Toplu sorgular **tek güçlü makinede** de çalışabilir (DuckDB / tek düğüm Spark) |
| Akış girişi (tepe) | 8,6 MB/s | — | 1 Gb/s ağın (~125 MB/s) ~%7'si; tek makine kaldırır |

Okuma süresi (H1 §5, NVMe ~5.000 MB/s varsayımı, hesap): 450 GB Parquet ≈ 90 s · 5,6 TB JSON ≈ 19 dk. Aynı JSON'u 1 Gb/s ağ üzerinden taşımak ≈ 12,4 saat.

**Karar:** Bu ölçekte işlem için küme **kapasite nedeniyle değil, hata toleransı nedeniyle** gerekli. Ham veri hacmi (5,6 TB) dağıtık bir nesne deposu ister; Parquet'e çevrilmiş veri tek makinenin sınırındadır. Ama tek Kafka düğümü ya da tek S3 düğümü çökünce bütün hat durur (bkz. Z11, `kanit/kirilma-deneyi-s3-*.txt`). Üretimde Kafka en az 3 düğüm, nesne deposu çoğaltmalı olmalıdır.

## 4.5 İlk tıkanan bileşen

**Akış işinin bellek durumu (tahmin, ölçülmedi).**
Kayıp sınırı (%1) için watermark ~28 dk olmalı (B, Z8). Tekrar ayıklama (`dropDuplicates` + watermark) son 28 dakikanın olaylarını bellekte tutar:
- ortalamada 15.000 × 60 × 28 ≈ 25 milyon olay × 143,5 B ≈ **3,6 GB**
- tepede 60.000 × 60 × 28 ≈ 100 milyon olay ≈ **14,5 GB**

Bunlar ham bayt; H1 §3'e göre bellekte nesne olarak tutulan veri 3–5 kat büyüyebilir. Yani tepe saatinde tek bir sürücünün belleği yetmeyebilir. Ağ ve disk hızı ise bu ölçekte sorun değil. İlk tıkanacak yer **bellek** (H1'in 1. darboğazı).

## 4.6 Veri 10 ve 100 katına çıksaydı

| | 1× (kart) | 10× | 100× |
|---|---|---|---|
| Ortalama / tepe hız | 15 bin / 60 bin olay/s | 150 bin / 600 bin olay/s | 1,5 M / 6 M olay/s |
| Tepe giriş | 8,6 MB/s | 86 MB/s | 861 MB/s |
| 30 gün ham JSON | 5,6 TB | 56 TB | 558 TB |
| 30 gün Parquet | 450 GB | 4,5 TB | 45 TB |
| Akış durumu (tepe, ham) | ~14,5 GB | ~145 GB | ~1,45 TB |

**10 katında:**
- Parquet bile birkaç TB → toplu işleme için **Spark kümesi** gerekli (H1: "> birkaç TB").
- Tepe girişi 86 MB/s, 1 Gb/s ağın (~125 MB/s) sınırına yaklaşıyor → Kafka bölüm sayısı ve düğüm sayısı artmalı, 10 Gb/s ağ.
- Akış durumu belleğe sığmaz → durum diskte tutulmalı (RocksDB durum deposu), akış işi birden çok yürütücüye bölünmeli.

**100 katında:**
- 558 TB ham JSON: ham veriyi JSON yerine sıkıştırılmış ikili biçimde (ör. Avro/Parquet) saklamak ya da ham saklama süresini kısaltmak zorunlu hale gelir.
- 861 MB/s giriş tek bir ağ bağlantısını aşar → birçok Kafka düğümü, birçok bölüm.
- ~28 dk watermark'ın durum maliyeti (~1,45 TB) savunulamaz → watermark kısaltılıp geç gelen veri ayrı bir düzeltme hattıyla (toplu) işlenir; kayıp sınırı ile uyarı süresi çekişmesi yeniden kurulur.

## 4.7 Neyi seçmedik?

- **Her şeyi tek makinede tutmak:** Parquet tek makineye sığsa da ham JSON (5,6 TB) ve hata toleransı bunu engeller.
- **Kapasiteyi ortalamaya göre kurmak:** tepe saatinde uyarı süresi kaçar (§4.3).
- **Saklamayı Parquet'e çevirip ham JSON'u hiç tutmamak:** 5,6 TB → 450 GB olurdu, ama ham veri "baştan hesapla" imkânı verir (H1: soğuk yolda ham veri durur). Kart ham verinin 30 gün saklanmasını istiyor.
