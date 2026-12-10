# Bu sistem nerede kırılır? · Z11 (notun %20'si)

> Sorumlu: C + hepsi (A: stop s3, B: stop kafka, C: tepe yük) · Önerilen uzunluk: en az 2 sayfa
> Girecekler: en az üç kırılma noktası (tetikleyen, belirti, ne yaparız); en az biri denenmiş, kanıtı kanit/kirilma-deneyi.*
> Her bölüm iki soruyu cevaplar: Ne yaptık? Neden böyle yaptık? Her sayının birimi ve kanit/ içindeki kaynağı yazılır.


## A'nın kısmı · depolama ve toplu hat (taslak, 2026-12-10)

### Kırılma noktaları (Z11 tablosuna girecek satırlar)

| Kırılma noktası | Tetikleyen ne? | Belirtisi ne, neye bakınca görürüz? | Ne yaparız? |
|---|---|---|---|
| **Tek S3 düğümü** (kit: tek SeaweedFS kapsayıcısı) | Depo durur, ağ kopar | Kısa kesintide hata yok, iş yalnız uzuyor (22 s kesinti → yazma 15 s yerine 74 s). Uzun kesintide iş ~5 dk sessizce yeniden deniyor, sonra `UnknownHostException` ile düşüyor. **Denendi** (`kanit/kirilma-deneyi-s3-*.txt`) | Çoğaltmalı depo (yönetilen S3 ya da SeaweedFS'te çoğaltma). İş süresi alarmı: normal sürenin 2 katını geçerse uyar. Düşen işi orkestratörle yeniden başlat; Delta'ya overwrite tekrar edilebilir, yarım iş tabloyu bozmaz |
| **Nesne deposunda atomik yeniden adlandırma yok** | Çıplak Parquet'e yazan iş yarıda kesilir | Klasör okunamıyor ya da **hatasız eksik** okunuyor (2.992.770 yerine 1.995.099 satır, 30 günün 20'si). **Denendi** (`kanit/a10-kesme-parquet*.txt`) | Tablo biçimi: toplu çıktı Delta'da. Aynı kesmede Delta tablosu bozulmadı (`kanit/a10-kesme-delta*.txt`) |
| **Olay kimliği yok** | Yeniden gönderilen olay bayt bayt aynı gelmez (ör. gönderim zamanı eklenir) | Tekrarlar ayıklanmaz, sayımlar şişer. Belirtisi: (sensor_id, olay_zamani) anahtarında birden çok satır (`kanit/a8-denetim.txt`: bugün 5 gerçek çakışma) | Üretici her olaya benzersiz bir kimlik koyar; tekrar o kimlikle ayıklanır (toplu ve akışta aynı tanım) |
| **Yarım işlerin dosyaları birikir** | Her düşen ya da kesilen yazma | Tablo klasörü büyür ama okunan veri değişmez. Deneylerden sonra 46 yetim dosya, 53,3 MB (en son sürümün okuduğu 30 dosyanın yanında) | Düzenli `VACUUM`; saklama süresi, zaman yolculuğunun ne kadar geriye gideceğine göre seçilir |

### Deney: toplu iş Delta'ya yazarken depo giderse? (`docker compose stop s3`)

**Ne yaptık?** Toplu işin yazma yolunu (ham JSON → temizle → Delta overwrite, 3 milyon satır) başlattık. İlk veri dosyası depoya yazıldığı anda `docker compose stop s3` çalıştırdık (`is/kirilma_s3.sh`). İki senaryo denedik: depo geri gelmiyor (uzun) ve depo 20 s sonra yeniden başlatılıyor (kısa).

**Ne gördük?**
- *Uzun kesinti:* İş **307 saniye** boyunca hiçbir şey yazmadan bekledi, sonra `TASK_WRITE_FAILED … UnknownHostException: s3: Name or service not known` ile düştü (çıkış kodu 1). Bu süreyi S3A'nın yeniden deneme ayarları belirliyor (`fs.s3a.attempts.maximum=20`, `fs.s3a.retry.limit=7`, `fs.s3a.retry.interval=500ms`). Delta tablosu 1. sürümde ve 2.992.770 satırda kaldı; yarım işin dosyaları yetim kaldı.
- *Kısa kesinti (22,1 s):* İş toparlandı ve tamamlandı; tablo 2. sürüme geçti, satır sayısı doğru. Ama yazma **73,7 s** sürdü, kesintisiz aynı iş 13,6 / 15,9 s sürüyor. İşin çıktısında tek bir hata satırı yok. 22 s'lik kesinti işi ~60 s uzattı, çünkü yeniden denemeler arasındaki bekleme her denemede artıyor.

**Neye bakınca gördük?** İşin çıkış kodu ve süresi, işin hata çıktısı, `DESCRIBE HISTORY` ile tablonun satır sayısı ve günlükte kaydı olmayan dosyaların sayısı.

**Gerçek bir sistemde ne yapardık?**
1. Depoyu tek düğümde tutmazdık.
2. Toplu işin süresini izler, normalin 2 katını geçince uyarı verirdik. Kısa kesinti hiçbir hata satırı bırakmıyor; tek belirtisi süre.
3. Düşen işi orkestratör (ör. Airflow) yeniden başlatırdı. Bu güvenli, çünkü Delta'ya yazma ya bütünüyle oluyor ya hiç olmuyor.
4. Yetim dosyaları düzenli `VACUUM` ile temizlerdik.
