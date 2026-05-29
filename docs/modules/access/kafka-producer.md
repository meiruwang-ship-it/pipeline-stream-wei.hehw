# Access Kafka Producer

## Purpose
说明预处理后的数据如何发送到 `access` Kafka。

## Scope
覆盖 topic、key、partition、重试、幂等、回放策略。

## Current Code Layout
代码位于 `access_tools/producer/src/access_producer/`，当前主要分为：
- `routine/`: 例行投递脚本
- `non_routine/`: 非例行、补数或专题投递脚本

当前已看到的国家脚本覆盖：
- `BR`
- `ID`
- `MY`
- `PH`
- `SG`
- `TH`
- `TW`
- `VN`

## Actual Producer Flow
```text
read stream_pipeline_ods_tmp_3 partition
  -> build version / source / region fields
  -> repartition Spark DataFrame
  -> foreachPartition create KafkaProducer
  -> batch send json payloads to access topic
```

## Routine Script Behavior
参考 `access_tools/producer/src/access_producer/routine/my_routine_send_access_kafka.py`：
- 支持三种模式：
  - `--source` + `--region`
  - `--sources` + `--regions`
  - `--region_sources`
- 从 `stream_pipeline_ods_tmp_3/region=<region>/source=<source>` 读取待发送数据
- 根据 `grass_date` 选择目标分区
- 将 DataFrame 重分区后，按 partition 并发发送
- 每个 partition 内创建一个 KafkaProducer
- 达到 `batch_size` 后按批发送，并在批次间 `sleep`
- 发送完成后 `flush` 和 `close`

## Non-Routine Script Behavior
参考 `access_tools/producer/src/access_producer/non_routine/sg_send_access_kafka.py`：
- 更多用于专题数据重投、局部补投或临时修复
- 常见方式是直接从指定 HDFS/Hive 数据集读取
- 手动补 `source`、`region`、`version`
- 直接调用 `send_df_to_kafka`
- 脚本中往往保留大量注释式 SQL / parquet 样例，作为临时操作模版

## Topics
- `test` 环境：`map_poi_access_test`
- `prod` 环境：`map_poi_access`

## Message Shape
Producer 发送的是 JSON 序列化后的整行记录。常见字段包括：
- `content_str`
- `region`
- `source`
- `version`

其中 `version` 常由发送时间戳和 source 组合而成，便于追踪投递批次。

## Partitioning And Concurrency
- `routine` 脚本通过 `--partition_size` 控制 Spark 侧并行度
- `non_routine` 脚本有的固定 `repartition(4)`，有的可配置
- KafkaProducer 是在 `foreachPartition` 中创建的，不是单机串行发送

## Authentication
- 使用 SASL/PLAIN 连接 Kafka
- 连接地址和 topic 依据 `execute_env` 在 test/prod 间切换

注意：
- 文档中不要复制明文凭据
- 代码里如需继续保留敏感配置，建议后续迁移到安全配置中心或环境变量

## Replay And Backfill
- 例行脚本适合按日期和 region/source 批量回放
- 非例行脚本适合专题修复和一次性补投
- 回放前要先确认临时层分区是否已准备好，并检查是否会重复发送

## Verification
- 检查目标 HDFS 分区是否有数据
- 检查发送日志是否有 success / error callback
- 检查 Kafka topic 是否有新增 offset
- 检查 `access` Flink 是否消费到对应 `version` 数据

## Related Code
- `access_tools/producer`
- `scripts`
- `src/main/java/com/shopee/map/access`
