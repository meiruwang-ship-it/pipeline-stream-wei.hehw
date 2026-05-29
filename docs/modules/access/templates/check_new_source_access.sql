-- 新 source 接入检查模板
-- 使用方式：
-- 1. 将 __TABLE_NAME__ 替换为真实表名
-- 2. 先跑 DESCRIBE 和样例数据
-- 3. 再根据真实字段名替换下面的候选字段
-- 4. 不要默认字段一定叫 id/address/latitude/longitude

-- =============================================
-- 1. 查看表结构
-- =============================================
DESCRIBE __TABLE_NAME__;

-- =============================================
-- 2. 抽取 10 条样例数据
-- =============================================
SELECT *
FROM __TABLE_NAME__
LIMIT 10;

-- =============================================
-- 3. 确认数据量
-- =============================================
SELECT COUNT(*) AS total_rows
FROM __TABLE_NAME__;

-- =============================================
-- 4. 唯一标识候选检查
-- 将 candidate_id 替换为真实字段名
-- =============================================
SELECT
  COUNT(*) AS total_rows,
  COUNT(DISTINCT candidate_id) AS distinct_ids,
  COUNT(*) - COUNT(DISTINCT candidate_id) AS duplicate_count,
  COUNT(CASE WHEN candidate_id IS NULL THEN 1 END) AS null_id_count
FROM __TABLE_NAME__;

-- =============================================
-- 5. 坐标字段候选检查
-- 将 candidate_lat / candidate_lon 替换为真实字段名
-- =============================================
SELECT
  COUNT(*) AS total_rows,
  COUNT(CASE WHEN candidate_lat IS NOT NULL AND candidate_lon IS NOT NULL THEN 1 END) AS has_coords,
  COUNT(CASE WHEN candidate_lat IS NULL OR candidate_lon IS NULL THEN 1 END) AS missing_coords,
  AVG(candidate_lat) AS avg_lat,
  AVG(candidate_lon) AS avg_lon,
  MIN(candidate_lat) AS min_lat,
  MAX(candidate_lat) AS max_lat,
  MIN(candidate_lon) AS min_lon,
  MAX(candidate_lon) AS max_lon
FROM __TABLE_NAME__;

-- =============================================
-- 6. 地址字段候选检查
-- 将 candidate_address 替换为真实字段名
-- =============================================
SELECT
  COUNT(*) AS total_rows,
  COUNT(CASE WHEN candidate_address IS NOT NULL AND candidate_address != '' THEN 1 END) AS has_address,
  COUNT(CASE WHEN candidate_address IS NULL OR candidate_address = '' THEN 1 END) AS missing_address,
  AVG(LENGTH(candidate_address)) AS avg_address_length
FROM __TABLE_NAME__;

-- =============================================
-- 7. 多候选字段非空率检查
-- 将字段名替换为真实候选列
-- =============================================
SELECT
  COUNT(*) AS total_rows,
  COUNT(CASE WHEN candidate_id IS NOT NULL THEN 1 END) AS id_count,
  COUNT(CASE WHEN candidate_address IS NOT NULL THEN 1 END) AS address_count,
  COUNT(CASE WHEN candidate_lat IS NOT NULL THEN 1 END) AS lat_count,
  COUNT(CASE WHEN candidate_lon IS NOT NULL THEN 1 END) AS lon_count,
  COUNT(CASE WHEN candidate_unique_id IS NOT NULL THEN 1 END) AS unique_id_count
FROM __TABLE_NAME__;
