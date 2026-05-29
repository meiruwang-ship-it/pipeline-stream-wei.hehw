# Replay Backfill

## Purpose
记录回放和补数的标准流程。

## Access Upstream
`access` 上游回放可参考：
- [access-upstream-operations.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/access-upstream-operations.md)

## Common Pattern: Search Sample To Raw Access Payload
常见需求是从某天已经进入 search 的线上结果中抽样，再反查原始接入 payload，用于重放、回灌、问题复现或新逻辑验证。

链路含义：

```text
search daily index_id
  -> dwd_pipeline_id_mapping_daily 找 pp_id / ods_id / unique_id
  -> map_pipeline_after_preprocess_df 按 unique_id 找 content_str/source/region
  -> 生成待重放输入
```

### Step 1: Random Sample Index IDs

```sql
SELECT index_id
FROM map_poi.app_pipeline_to_search_daily
WHERE grass_date = '2026-04-23'
  AND index_id IS NOT NULL
ORDER BY rand(20260423)
LIMIT 20000;
```

说明：
- `rand(20260423)` 让抽样可复现
- 如果数据量很大，`ORDER BY rand()` 成本较高，可以先按分区、hash 或业务条件缩小范围

### Step 2: Map Index ID To Raw Unique ID

```sql
SELECT
    index_id,
    pp_id,
    ods_id,
    REGEXP_EXTRACT(ods_id, '_(.*)', 1) AS unique_id
FROM map_poi.dwd_pipeline_id_mapping_daily
WHERE region = 'SG'
  AND grass_date = '2026-04-23';
```

说明：
- `index_id` 是 search / index 侧对象 ID
- `pp_id` 是 pipeline 内部标准化后的对象 ID
- `ods_id` 是 access 入库后的原始 ODS ID
- `REGEXP_EXTRACT(ods_id, '_(.*)', 1)` 取第一个 `_` 后面的部分，通常用于还原 preprocess 层的 `unique_id`

注意：
- 如果 `ods_id` 本身没有 `_`，该表达式会得到空字符串
- 如果 raw unique id 内部也包含 `_`，这个表达式会保留第一个 `_` 后的全部内容

### Step 3: Join Back To Preprocess Table

```sql
SELECT
    m.index_id,
    m.pp_id,
    m.ods_id,
    m.unique_id,
    r.content_str,
    r.source,
    r.region
FROM (
    SELECT
        index_id,
        pp_id,
        ods_id,
        REGEXP_EXTRACT(ods_id, '_(.*)', 1) AS unique_id
    FROM map_poi.dwd_pipeline_id_mapping_daily
    WHERE region = 'SG'
      AND grass_date = '2026-04-23'
      AND index_id IN (
          SELECT index_id
          FROM map_poi.app_pipeline_to_search_daily
          WHERE grass_date = '2026-04-23'
            AND index_id IS NOT NULL
          ORDER BY rand(20260423)
          LIMIT 20000
      )
) m
JOIN (
    SELECT
        unique_id,
        content_str,
        source,
        region
    FROM map_poi.map_pipeline_after_preprocess_df
    WHERE region = 'SG'
      AND grass_date = '2025-06-05'
      AND unique_id IS NOT NULL
) r
ON m.unique_id = r.unique_id;
```

说明：
- `mapping` / `search` 日期通常表示线上结果所在日期
- `map_pipeline_after_preprocess_df` 日期表示原始接入 payload 所在的 preprocess 分区
- 两个日期可以不同，这表示用某天的线上结果集合去回溯另一批历史原始输入

## Deduplication
如果 `map_pipeline_after_preprocess_df` 中同一个 `unique_id` 有多条记录，join 会放大。可以先去重：

```sql
WITH raw_dedup AS (
    SELECT
        unique_id,
        content_str,
        source,
        region
    FROM (
        SELECT
            unique_id,
            content_str,
            source,
            region,
            row_number() over (
                partition by unique_id
                order by source
            ) AS rn
        FROM map_poi.map_pipeline_after_preprocess_df
        WHERE region = 'SG'
          AND grass_date = '2025-06-05'
          AND unique_id IS NOT NULL
    ) t
    WHERE rn = 1
)
SELECT *
FROM raw_dedup;
```

实际排序字段应优先使用更稳定的业务字段，例如版本、更新时间、数据质量分或是否有坐标。

## Output Shape For Replay
重放输入至少保留：

- `content_str`
- `source`
- `region`
- `version`

建议同时保留：

- `index_id`
- `pp_id`
- `ods_id`
- `unique_id`
- `replay_batch_id`
- `sample_reason`

示例：

```sql
SELECT
    content_str,
    source,
    region,
    concat('replay_', '20260513', '_', source) AS version,
    index_id,
    pp_id,
    ods_id,
    unique_id
FROM joined_sample;
```

## Validation Checklist
回放前确认：

1. 抽样 `index_id` 数量符合预期
2. mapping join 后没有异常丢失
3. `unique_id` join 后没有明显放大
4. `content_str` 是 JSON 字符串
5. `source` 已被 Java `Core.processODS` 支持
6. 先发 test topic，不直接发 prod
7. 明确是否需要后续 snapshot merge

## Safety Notes
- 不要在未确认样本范围时直接发 Kafka
- 不要把历史 replay 和正式增量版本混在同一个 `version`
- 如果要复用 `rerun_by_pp_id.py`，先确认 `join_key` 是 `pp_id` 还是 `unique_id`
- 如果回放后要更新全量表，必须单独确认 snapshot merge
