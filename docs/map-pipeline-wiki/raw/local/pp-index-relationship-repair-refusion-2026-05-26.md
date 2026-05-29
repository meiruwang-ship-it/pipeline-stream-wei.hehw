# pp2index / index2pps 关系异常修复与重融流程来源记录

captured: 2026-05-26
source_type: user-workflow-notes

## 背景

用户需要查询 PP 数据和 index 数据的对应关系，并以各地区 pp2index 关系表为正确答案，检查和修复对应地区的 index2pps 关系表。表名中的地区位需要按国家替换，例如 `id`、`sg`、`my`、`th`、`br` 等。

## 核心判断口径

- `map_poi.dwd_pipeline_pp2index_${region_lower}_relationship_daily` 记录 `pp_id -> index_id`，作为 truth / 正确答案；`${region_lower}` 取 `id`、`sg`、`my`、`th`、`br` 等。
- `map_poi.dwd_pipeline_index2pps_${region_lower}_relationship_daily` 记录 `index_id -> pp_ids`，理论上应该等价于从 pp2index 反向聚合得到的结果。
- 异常判断应以 pp2index 为基准，不把两个表视为同等可信来源。

## 修复链路

1. 用 Spark 查 diff，产出异常 `index_id`。
2. 用 pp2index 重建正确的 index2pps Hive 修复分区。
3. 验证修复分区与 pp2index 反推结果一致。
4. 通过平台 Hive -> HBase 同步/注入，把正确关系写入线上 HBase。
5. 基于异常 `index_id` 生成重融控制数据，落到 HDFS parquet，例如 `hdfs://R2/projects/map_poi/hdfs/dev/lipeng/hdfsflie/my-split-refusion-20260507`。
6. 发数脚本读取该 HDFS path，通过 Kafka 触发线上重融。

## 重融控制数据字段

- `index_id`: 有问题且需要重融的 index。
- `pp_id`: 该 index 正确绑定的任意一条 PP，用于触发重融。
- `source`: PP 数据来源，是发 Kafka 所需字段。
- `region`: 国家/区域，是发 Kafka 所需字段。

## 关键理解

- Hive -> HBase 注入修的是线上关系输入，即 `index_id -> pp_ids`。
- 数据重融修的是已经基于旧关系生成过的 index 成品结果。
- 必须先注入正确关系，再发 Kafka 重融，否则重融时仍可能读到旧关系。

## 待人工确认

- `dwd_pipeline_index2pps_${region_lower}_relationship_daily` 的真实 schema、分区字段和 `pp_ids` 类型。
- Hive -> HBase 注入任务的具体 DataHub/RAM 任务名、同步方式是 upsert、overwrite 还是需要 truncate。
- 发数脚本所在 Data Studio 任务、运行环境和 Kafka topic 配置。
- 对于只存在于旧 index2pps、但 pp2index 中没有任何 PP 的残留 index，应走清理/delete/refresh_delete 还是另一个补救链路。
