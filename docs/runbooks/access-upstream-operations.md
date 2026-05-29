# Access Upstream Operations

## Purpose
记录 `access` 上游链路的常见运行方式，包括离线预处理、Kafka 投递、例行与非例行回放。

## Scope
覆盖：
- `access_tools/preprocess`
- `access_tools/producer`

不覆盖：
- `access` Flink 作业提交流程
- 下游 `standardization`、`control` 等模块操作

## Pipeline Order
```text
1. run preprocess
2. verify HDFS intermediate partition
3. run producer
4. verify Kafka
5. verify access flink consumption
```

## Before You Run
- 确认目标 `grass_date`
- 确认 `region` 和 `source`
- 确认是否跑 `test` 还是 `prod`
- 确认 HDFS 上游分区已准备好
- 确认这次是例行发送还是非例行补投

## Preprocess

### Common Pattern
大部分预处理脚本都支持至少：
- `--grass_date`

部分脚本还需要：
- `--region`
- `--source`

通常用 `spark-submit` 运行，示例：

```bash
spark-submit access_tools/preprocess/src/access_preprocess/my/my_google_preprocess_insert.py \
  --grass_date 2026-05-10
```

```bash
spark-submit access_tools/preprocess/src/access_preprocess/br/br_user_preprocess_insert.py \
  --grass_date 2026-05-10 \
  --region BR \
  --source user
```

```bash
spark-submit access_tools/preprocess/src/access_preprocess/vn/vn_user_preprocess_insert.py \
  --grass_date 2026-05-10
```

### Expected Output
预处理完成后，数据通常会写入：

```text
hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=<REGION>/source=<SOURCE>/grass_date=<DATE>
```

### Verify Preprocess
- 检查脚本日志里是否有输入量、去重量、处理后数据量
- 检查目标 HDFS 分区是否生成
- 抽样检查 `content_str/source/region/grass_date` 是否齐全

## Routine Producer

### When To Use
- 正常例行接入
- 按日期批量投递
- 同时处理多个 `region/source`

### Supported Modes
`routine/*_routine_send_access_kafka.py` 当前支持 3 种模式：

1. 单 `region` 单 `source`
2. 多 `region` 多 `source`
3. 自定义 `region -> source list`

### Single Region Single Source
```bash
spark-submit access_tools/producer/src/access_producer/routine/th_routine_send_access_kafka.py \
  --batch_size 500 \
  --partition_size 8 \
  --execute_env test \
  --grass_date 2026-05-10 \
  --region TH \
  --source user
```

### Multi Region Multi Source
```bash
spark-submit access_tools/producer/src/access_producer/routine/th_routine_send_access_kafka.py \
  --batch_size 500 \
  --partition_size 8 \
  --execute_env test \
  --grass_date 2026-05-10 \
  --regions TH,VN \
  --sources user,google
```

### Custom Region Source Mapping
```bash
spark-submit access_tools/producer/src/access_producer/routine/th_routine_send_access_kafka.py \
  --batch_size 500 \
  --partition_size 8 \
  --execute_env test \
  --grass_date 2026-05-10 \
  --region_sources "TH:user,google,spx_driver;VN:user,foody"
```

### Environment Switch
- `--execute_env test` -> `map_poi_access_test`
- `--execute_env prod` -> `map_poi_access`

### Verify Routine Producer
- 检查日志里是否打印 mode、regions、sources
- 检查发送 success / error callback
- 检查 Kafka offset 是否增长
- 检查 `access` Flink 是否消费到对应 `version`

## Non-Routine Producer

### When To Use
- 专题补数
- 临时重投
- 局部修复
- 从指定 SQL / parquet 结果直接发 Kafka

### Typical Pattern
非例行脚本通常需要先根据业务修改脚本内的数据读取逻辑，再运行。例如：

```bash
spark-submit access_tools/producer/src/access_producer/non_routine/sg_send_access_kafka.py \
  --batch_size 500 \
  --execute_env test
```

注意：
- `non_routine` 脚本经常带大量注释掉的 SQL / parquet 样例
- 运行前要先确认脚本当前启用的那一段逻辑是不是本次想要发送的数据
- 非例行脚本更容易重复投递，需要先确认幂等和回放范围

## Recommended Operating Checklist
1. 先跑 preprocess，确认中间层有数据。
2. 再跑 producer，不要跳过中间层校验。
3. 小流量先打 `test`，确认消息结构正确后再进 `prod`。
4. 用单 `region/source` 试跑后，再放大到多 `region/source`。
5. 对 non-routine 脚本，先检查脚本内启用的数据读取片段。
6. 如果新增或修改了接入脚本，最后刷新并校验 catalog。

## Catalog Maintenance
当以下内容发生变化时：
- 新增 preprocess 脚本
- 删除或重命名 preprocess 脚本
- 新增或删除 routine producer
- 新增或删除 non-routine producer
- 某个 region/source 的覆盖状态变化

执行：

```bash
python3 access_tools/generate_access_catalog.py
python3 access_tools/validate_access_catalog.py
```

预期结果：
- `generate_access_catalog.py` 会刷新：
  - `docs/modules/access/access-manifest.yaml`
  - `docs/modules/access/coverage-matrix.md`
- `validate_access_catalog.py` 会检查：
  - manifest 路径是否存在
  - coverage / README 入口是否完整
  - 文档中引用的脚本是否真实存在

## Re-Extract By pp_id SQL Pattern

通过 pp_id 列表从 after_preprocess 表抽取数据重发的标准 SQL 模式：

**pp_id 模式**（tmp 表用 pp_id，需经 mapping 转换）：
```sql
SELECT t3.*
FROM <filter_table> t1
LEFT JOIN (
    SELECT pp_id, REGEXP_EXTRACT(ods_id, '_(.*)', 1) AS unique_id
    FROM map_poi.dwd_pipeline_id_mapping_daily
    WHERE region = '<REGION>' AND grass_date = '<DATE>'
) t_map ON t1.pp_id = t_map.pp_id
LEFT JOIN (
    SELECT * FROM (
        SELECT *, ROW_NUMBER() OVER(PARTITION BY unique_id ORDER BY 1) AS rn
        FROM map_poi.map_pipeline_after_preprocess_df
        WHERE region = '<REGION>' AND grass_date = '<DATE>'
    ) t WHERE rn = 1
) t3 ON t_map.unique_id = t3.unique_id
WHERE t3.unique_id IS NOT NULL
```

关键点：`dwd_pipeline_id_mapping_daily` 没有 `unique_id` 列，需通过 `REGEXP_EXTRACT(ods_id, '_(.*)', 1)` 从 `ods_id` 提取（去掉第一个 `_` 前缀）。

工具：`rerun_by_pp_id.py --join_key pp_id --filter_table <table> --region <REGION>`

## Common Pitfalls
- preprocess 写入路径和 producer 读取路径不一致
- `source` 名称不一致，例如脚本名叫 `spx`，实际发送用 `spx_driver`
- `grass_date` 格式不一致
- `SG` / `TW` 当前没有 routine producer
- 某些脚本存在特殊日期逻辑，例如 TH `spx_driver`

## Related Docs
- [../modules/access/offline-preprocess.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/offline-preprocess.md)
- [../modules/access/kafka-producer.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/kafka-producer.md)
- [../modules/access/coverage-matrix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/coverage-matrix.md)
