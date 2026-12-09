# -*- coding: utf-8 -*-
"""Adım 10.4 yardımcısı (araclar konteynerinde çalışır): hedef önekte yazılan ilk YENİ part- dosyasını bekler.
is/a10_kesme.sh kesme anını buna göre seçer: iş gerçekten dosya yazarken kesilsin.
  python is/a10_izle.py <kova> <önek> [son]   → ilk yeni dosya görünce adını ve zamanını yazıp çıkar
  son: yalnız son konuma taşınmış dosyayı say (_temporary dışındaki), yani işin commit aşamasını bekle
"""
import sys
import time

import boto3

kova, onek = sys.argv[1], sys.argv[2]
yalniz_son = len(sys.argv) > 3 and sys.argv[3] == "son"
s3 = boto3.client("s3", endpoint_url="http://s3:8333", aws_access_key_id="bsm461",
                  aws_secret_access_key="bsm461-gizli", region_name="us-east-1")


def anahtarlar():
    sayfa = s3.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek)
    return {o["Key"] for p in sayfa for o in p.get("Contents", [])}


taban = anahtarlar()
print(f"izleniyor: s3://{kova}/{onek} · başlangıçta {len(taban)} nesne", flush=True)
while True:
    yeni = [k for k in anahtarlar() - taban if "part-" in k and not (yalniz_son and "_temporary" in k)]
    if yeni:
        print(f"İLK YENİ DOSYA {time.time():.3f} {sorted(yeni)[0]}", flush=True)
        break
    time.sleep(0.1)
