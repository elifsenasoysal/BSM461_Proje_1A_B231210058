# -*- coding: utf-8 -*-
"""Adım 8 kararlarının denetimi (DuckDB, yalnız okur). Kararların dayandığı varsayımları veride sınar.

  docker compose exec araclar python analiz/a8_denetim.py      → kanit/a8-denetim.txt

  1. Tekrar tanımı: birebir satır mı, doğal anahtar (sensor_id, olay_zamani) mı?
  2. Değer aralıkları: temiz veride makul olmayan değer var mı?
  3. Anomali tek değişkenle tanımlanabilir mi? Sıcaklık sıçraması ile titreşim birlikte mi görülüyor?
  4. tarih=… klasörleri UTC günü: Türkiye gününe göre başka klasöre düşen satır oranı
"""
import duckdb

c = duckdb.connect()
c.sql("INSTALL httpfs; LOAD httpfs; SET s3_endpoint='s3:8333'; SET s3_access_key_id='bsm461'; "
      "SET s3_secret_access_key='bsm461-gizli'; SET s3_use_ssl=false; SET s3_url_style='path';")
c.sql("CREATE TABLE t AS SELECT * FROM read_parquet('s3://islenmis/iot/*/*.parquet', hive_partitioning=true)")
c.sql("""CREATE TABLE h AS SELECT * FROM read_json('s3://ham/iot/*/*.jsonl', format='newline_delimited',
         columns={olay_zamani:'VARCHAR', sensor_id:'VARCHAR', bolge:'VARCHAR', sicaklik:'DOUBLE', nem:'DOUBLE', titresim:'DOUBLE'})""")
out = []

r = c.sql("""SELECT count(*) AS n,
                    count(*) - (SELECT count(*) FROM (SELECT DISTINCT * FROM h)) AS birebir,
                    (SELECT count(*) FROM h WHERE sensor_id IS NOT NULL)
                      - (SELECT count(*) FROM (SELECT DISTINCT sensor_id, olay_zamani FROM h WHERE sensor_id IS NOT NULL)) AS anahtar
             FROM h""").fetchone()
out.append(f"1. tekrar · ham satır {r[0]:,} · birebir aynı satır fazlası {r[1]:,} · "
           f"(sensor_id, olay_zamani) anahtarına göre fazlası {r[2]:,} (sensor_id dolu satırlarda)")
r = c.sql("""SELECT count(*) FROM (SELECT sensor_id, olay_zamani FROM (SELECT DISTINCT * FROM h)
             WHERE sensor_id IS NOT NULL GROUP BY 1, 2 HAVING count(*) > 1)""").fetchone()
out.append(f"   birebir tekrarlar atıldıktan sonra aynı anahtarı paylaşan FARKLI satır çifti: {r[0]}")

r = c.sql("""SELECT min(sicaklik), max(sicaklik), min(nem), max(nem), min(titresim), max(titresim),
                    min(olay_zamani), max(olay_zamani), count(DISTINCT sensor_id) FROM t""").fetchone()
out.append(f"2. aralık · sıcaklık {r[0]}–{r[1]} °C · nem {r[2]}–{r[3]} · titreşim {r[4]}–{r[5]} · "
           f"zaman {r[6]} – {r[7]} · {r[8]} sensör")

r = c.sql("""WITH m AS (SELECT sensor_id, median(sicaklik) AS md FROM t GROUP BY 1)
             SELECT sum((abs(sicaklik - md) > 10 AND titresim < 1)::INT),
                    sum((abs(sicaklik - md) > 10 AND titresim >= 1)::INT),
                    sum((abs(sicaklik - md) <= 10 AND titresim >= 1)::INT)
             FROM t JOIN m USING (sensor_id) WHERE sicaklik IS NOT NULL AND titresim IS NOT NULL""").fetchone()
out.append(f"3. anomali · sensör medyanından > 10 °C sapma: titreşim normal {r[0]:,} · titreşim ≥ 1 {r[1]:,} · "
           f"titreşim ≥ 1 ama sıcaklık normal {r[2]:,}")

r = c.sql("SELECT 100 * avg((CAST(olay_zamani + INTERVAL 3 HOUR AS DATE) <> tarih)::INT) FROM t").fetchone()
out.append(f"4. gün sınırı · Türkiye gününe göre başka tarih klasörüne düşen satır: %{r[0]:.1f}")

metin = "\n".join(out)
print(metin)
with open("/kit/kanit/a8-denetim.txt", "w", encoding="utf-8") as f:
    f.write(metin + "\n")
