# Kapak

**BSM 461 Büyük Veriye Giriş · Dönem Projesi · 2026-2027 Güz**
Sakarya Üniversitesi · Bilgisayar Mühendisliği · Dr. Öğr. Üyesi Sümeyye Kaynak

| | |
|---|---|
| Grup kodu | `B231210058` |
| Şube | 1A |
| Şablon | 3 · IoT sensör telemetrisi ve anomali (`--sablon iot`, Kafka konusu `sensorler`) |
| Üyeler | Elif Sena Soysal (B231210059) · İrem Güzel (B231210058) · Melike Türkdal (B241210355) |
| Depo | https://github.com/elifsenasoysal/BSM461_Proje_1A_B231210058 |
| Teslim commit'i | `_teslim günü: git rev-parse teslim çıktısı_` |
| Teslim tarihi | 11 Aralık 2026 |

## Senaryo kartı

`docker compose exec araclar python araclar/senaryo.py --grup B231210058 --sablon iot` (`kanit/senaryo.txt`)

| Koşul | Değer | Dayandığı kararlar |
|---|---|---|
| Sistem | bir sensör ağı (200 sensör, 7 bölge) | |
| Ortalama hız | saniyede 15.000 ölçüm | Z1 ölçek |
| Tepe yük | en yoğun saatte ortalamanın 4 katı | Z1 kapasite, Z8 bölüm sayısı, Z11 tepe yük deneyi |
| Uyarı süresi | akış sorusunun cevabı en geç 600 s'de | Z8 çıktı modu |
| Geç veri | olayların %15'i en fazla 30 dk geç | Z8 watermark |
| Kayıp sınırı | geç kalıp atılan olay en fazla %1 | Z8 watermark |
| Saklama | ham veri 30 gün | Z1 hacim, Z4 dosya düzeni |
| Servis sorgusu | p99 en fazla 50 ms | Z6 servis deposu |
