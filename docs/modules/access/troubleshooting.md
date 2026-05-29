# Access Troubleshooting

## Purpose
沉淀 `access` 入口链路的常见故障与定位步骤。

## Common Areas
- 上游预处理字段缺失
- Kafka 消息格式异常
- topic 配置错误
- Flink 消费正常但下游为空

## Troubleshooting By Stage
1. 预处理无产出
- 检查 Hive / HDFS 原始分区是否存在
- 检查 `grass_date` 是否正确
- 检查 region/source 过滤条件是否过严
- 检查历史 diff 是否把新增数据全部过滤掉

2. 临时层有数据但 Producer 没发出
- 检查 producer 脚本读取的 HDFS 路径是否与 preprocess 写入路径一致
- 检查 `execute_env` 是否正确
- 检查 `batch_size`、`partition_size` 是否异常
- 检查发送日志里的 error callback

3. Kafka 有消息但 Flink 未处理
- 检查 producer 写入的是 `map_poi_access` 还是 `map_poi_access_test`
- 检查 Flink 当前环境是否对应正确的 `accessConfig`
- 检查 consumer group 和 topic 配置
- 检查 `setStartFromLatest()` 是否导致历史消息没有被消费

4. Flink 消费了但没有下游结果
- 检查 `ODSInputProcessFunction` 是否反序列化失败
- 检查 `Core.processODS` 是否返回了 `null`
- 检查 trace 中是否有 `transform_input_msg_exception`
- 检查 `content_str` 结构是否与当前 Java 逻辑兼容

## High-Risk Areas
- `content_str` 字段结构变更
- region/source 命名不一致
- routine 与 non-routine 脚本逻辑分叉
- 脚本中存在硬编码 HDFS 路径和 Kafka 配置
- 某些国家脚本文件名和实现风格不统一，容易漏改

## Related Docs
- [../../runbooks/kafka-debug.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/kafka-debug.md)
- [../../runbooks/replay-backfill.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/replay-backfill.md)
