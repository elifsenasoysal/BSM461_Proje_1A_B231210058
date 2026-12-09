#!/usr/bin/env bash
# Adım 10.4 · atomik yazma deneyi (Z7). Depo kökünde çalıştırın:  bash is/a10_kesme.sh delta|parquet [gecikme_s] [an]
#   an = ilk (varsayılan): ilk yeni dosya geçici klasörde görününce · son: ilk dosya son konuma taşınınca
#   (yalnız parquet; işin commit aşaması, dosyaların _temporary'den son yerine kopyalandığı an)
#
# 1. Yazma işini başlatır (is/a10_kesme.py --yaz <hedef>): ham JSON → temizle → overwrite, 3 milyon satır.
# 2. Hedefte ilk yeni veri dosyası görününce <gecikme_s> (varsayılan 1) saniye bekler.
# 3. İşi Ctrl+C'nin gönderdiği sinyalle (SIGINT) keser. Betikle kesmenin tek farkı, anın tekrarlanabilir olması.
# 4. Hedefin durumunu yazar (is/a10_kesme.py --kontrol <hedef>) → kanit/a10-kesme-<hedef>.txt
set -u
HEDEF=${1:?delta ya da parquet}; GECIKME=${2:-1}; AN=${3:-ilk}
case $HEDEF in
  delta)   KOVA=tablolar; ONEK=iot/ ;;
  parquet) KOVA=islenmis; ONEK=iot_kesme/ ;;
  *) echo "delta ya da parquet"; exit 1 ;;
esac
KAYIT=kanit/a10-kesme-$HEDEF.txt
[ "$AN" = son ] && KAYIT=kanit/a10-kesme-$HEDEF-commit.txt
: > "$KAYIT"
{ echo "Adım 10.4 · yarıda kesme deneyi · hedef: $HEDEF · $(date '+%Y-%m-%d %H:%M:%S')"
  echo "Kesme: ilk yeni veri dosyası ($AN konum) göründükten $GECIKME s sonra SIGINT (Ctrl+C ile aynı sinyal)"; } | tee -a "$KAYIT"

if [ "$HEDEF" = parquet ]; then
  echo "Önce: deney klasörüne sağlam kopya" | tee -a "$KAYIT"
  docker compose exec -T spark spark-submit is/a10_kesme.py --hazirla 2>/dev/null | grep "^Hazır" | sed 's/^/   /' | tee -a "$KAYIT"
fi

docker compose exec -T spark spark-submit is/a10_kesme.py --yaz "$HEDEF" > /tmp/a10-yaz-$HEDEF.log 2>&1 &
IS=$!
docker compose exec -T araclar python is/a10_izle.py "$KOVA" "$ONEK" "$AN" | tee /tmp/a10-izle-$HEDEF.log
sleep "$GECIKME"
docker compose exec -T spark pkill -INT -f "a10_kesme.py --yaz"
KESME=$(python3 -c 'import time; print(f"{time.time():.3f}")')
wait $IS; KOD=$?

BASLA=$(grep -o 'YAZMA BAŞLADI [0-9.]*' /tmp/a10-yaz-$HEDEF.log | awk '{print $3}')
ILK=$(grep -o 'İLK YENİ DOSYA [0-9.]*' /tmp/a10-izle-$HEDEF.log | awk '{print $4}')
{ python3 - "$BASLA" "$ILK" "$KESME" <<'PY'
import sys
b, i, k = (float(x) if x else None for x in sys.argv[1:])
print(f"İş başladı → ilk dosya {i - b:.1f} s · ilk dosya → kesme {k - i:.1f} s" if b and i else "zamanlar okunamadı")
PY
  echo "İşin çıkış kodu: $KOD · 'YAZMA BİTTİ' satırı: $(grep -c 'YAZMA BİTTİ' /tmp/a10-yaz-$HEDEF.log) (0 = iş tamamlanmadan kesildi)"; } | tee -a "$KAYIT"

docker compose exec -T -e KAYIT="$KAYIT" spark spark-submit is/a10_kesme.py --kontrol "$HEDEF" 2>/dev/null | grep -v "^$"
