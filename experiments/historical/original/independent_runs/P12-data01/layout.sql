SET threads=1; SET memory_limit='2GiB'; ATTACH 'matched.duckdb' AS probe (STORAGE_VERSION 'v1.3.0', ROW_GROUP_SIZE 24576);

CREATE TABLE probe.large_set AS
WITH perm AS (
  SELECT i, i // 24576 AS epoch, ((i % 2048)*(613+2*(i//24576)) + 127*(i//24576)) % 2048 AS slot, (i % 24576)//2048 AS batch
  FROM range(786432) t(i)
), ids AS (
  SELECT *,CASE WHEN slot<1280 THEN slot%128 ELSE 128+(batch*768+slot-1280)%6144 END AS did FROM perm
)
SELECT i::UINTEGER AS id, (slot<1280)::UTINYINT AS hot, (slot>=768)::UTINYINT AS wide,
 (slot<256)::UTINYINT AS hot256, (slot>=1792)::UTINYINT AS wide256,
 CASE WHEN FALSE THEN NULL ELSE repeat('abcdefghijklmno',6) || repeat('x', ((did+epoch*3)%8)::INTEGER) ||
 '77' || repeat('z', (7-(did+epoch*3)%8)::INTEGER) || '_dict_' || lpad(epoch::VARCHAR,3,'0') || '_key_' || lpad(did::VARCHAR,7,'0') END AS s
FROM ids ORDER BY i;

CREATE TABLE probe.small_set AS
WITH perm AS (
  SELECT i, i // 24576 AS epoch, ((i % 2048)*(613+2*(i//24576)) + 127*(i//24576)) % 2048 AS slot, (i % 24576)//2048 AS batch
  FROM range(786432) t(i)
), ids AS (
  SELECT *,CASE WHEN slot<1280 THEN slot%128 ELSE 128+(batch*768+slot-1280)%3072 END AS did FROM perm
)
SELECT i::UINTEGER AS id, (slot<1280)::UTINYINT AS hot, (slot>=768)::UTINYINT AS wide,
 (slot<256)::UTINYINT AS hot256, (slot>=1792)::UTINYINT AS wide256,
 CASE WHEN FALSE THEN NULL ELSE repeat('abcdefghijklmno',6) || repeat('x', ((did+epoch*3)%8)::INTEGER) ||
 '77' || repeat('z', (7-(did+epoch*3)%8)::INTEGER) || '_dict_' || lpad(epoch::VARCHAR,3,'0') || '_key_' || lpad(did::VARCHAR,7,'0') END AS s
FROM ids ORDER BY i;
CHECKPOINT probe; DETACH probe;
