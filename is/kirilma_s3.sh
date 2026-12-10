#!/usr/bin/env bash
# Adım 14 · kırılma deneyi (Z11): toplu iş Delta tablosuna yazarken nesne deposu (S3) giderse?
# Depo kökünde:  bash is/kirilma_s3.sh <kesinti_s>
#   kesinti_s = 0   → depo, iş kendiliğinden bitene/düşene kadar kapalı kalır (en çok TAVAN saniye)
#   kesinti_s = N   → depo N saniye sonra yeniden başlatılır; iş toparlanıyor mu?
# Yazma işi Adım 10'dakiyle aynı (is/a10_kesme.py --yaz delta: ham JSON → temizle → Delta overwrite).
# Kanıt: kanit/kirilma-deneyi-s3-<uzun|kisa>.txt
set -u
KESINTI=${1:?kesinti_s}; TAVAN=${TAVAN:-480}
[ "$KESINTI" = 0 ] && AD=uzun || AD=kisa
KAYIT=kanit/kirilma-deneyi-s3-$AD.txt; LOG=/tmp/kirilma-s3-$AD.log
simdi() { python3 -c 'import time; print(f"{time.time():.1f}")'; }
fark() { python3 -c "print(f'{$2 - $1:.1f}')"; }
: > "$KAYIT"
{ echo "Kırılma deneyi · toplu iş Delta'ya yazarken S3 durduruldu · $(date '+%Y-%m-%d %H:%M:%S')"
  [ "$KESINTI" = 0 ] && echo "Senaryo: uzun kesinti (depo, iş bitene ya da $TAVAN s geçene kadar kapalı)" \
                     || echo "Senaryo: kısa kesinti (depo $KESINTI s sonra yeniden başlatıldı)"
  echo "Önce:"; } | tee -a "$KAYIT"
docker compose exec -T -e KAYIT=../tmp/kirilma-once.txt spark spark-submit is/a10_kesme.py --kontrol delta 2>/dev/null \
  | grep -E "HISTORY|okunan" | tee -a "$KAYIT"

docker compose exec -T spark spark-submit is/a10_kesme.py --yaz delta > "$LOG" 2>&1 &
IS=$!
docker compose exec -T araclar python is/a10_izle.py tablolar iot/ > /dev/null
T_DUR=$(simdi); docker compose stop s3 > /dev/null 2>&1
echo "S3 durduruldu (iş ilk dosyalarını yazıyordu)" | tee -a "$KAYIT"
if [ "$KESINTI" != 0 ]; then
  sleep "$KESINTI"; docker compose start s3 > /dev/null 2>&1; T_BASLA=$(simdi)
  echo "S3 yeniden başlatıldı: kesinti $(fark "$T_DUR" "$T_BASLA") s" | tee -a "$KAYIT"
fi
while kill -0 $IS 2>/dev/null; do
  [ "$(python3 -c "print(int($(simdi) - $T_DUR > $TAVAN))")" = 1 ] && { echo "TAVAN aşıldı: iş $TAVAN s sonra hâlâ çalışıyor, Ctrl+C ile kesildi" | tee -a "$KAYIT"; docker compose exec -T spark pkill -INT -f "a10_kesme.py --yaz"; }
  sleep 2
done
wait $IS; KOD=$?; T_SON=$(simdi)
{ echo "İş bitti: S3 durdurulduktan $(fark "$T_DUR" "$T_SON") s sonra · çıkış kodu $KOD · 'YAZMA BİTTİ': $(grep -c 'YAZMA BİTTİ' "$LOG")"
  grep -m1 "S3A yeniden deneme" "$LOG"
  echo "İşin günlüğünden ilk hata satırları:"
  grep -E "Exception|Error|WARN.*(retry|Retry|s3)" "$LOG" | grep -v "^\s*at " | cut -c1-220 | awk '!g[$0]++' | head -6 | sed 's/^/   /'; } | tee -a "$KAYIT"

if [ "$KESINTI" = 0 ]; then docker compose start s3 > /dev/null 2>&1; fi
until [ "$(docker inspect -f '{{.State.Health.Status}}' bsm461-s3)" = healthy ]; do sleep 2; done
echo "Sonra (S3 yeniden ayakta):" | tee -a "$KAYIT"
docker compose exec -T -e KAYIT="$KAYIT" spark spark-submit is/a10_kesme.py --kontrol delta 2>/dev/null | grep -v "^$" | grep -v "^Kesmeden"
