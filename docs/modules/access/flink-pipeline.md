# Access Flink Pipeline

## Purpose
说明 `access` 模块内的 Flink 主链路。

## Scope
覆盖主要入口类、核心 process function、输入输出和与下游的交接。

## Main Entry
主入口：
- `src/main/java/com/shopee/map/access/AccessFlinkMain.java`

核心处理类：
- `ODSInputProcessFunction`
- `AccessProcessFunction`
- `ODSOutputKafkaProcessFunction`
- `Core`

## Actual Flow
```text
access high / mid / low kafka
  -> rate limit
  -> ODSInputProcessFunction
  -> union
  -> init HBase helper
  -> AccessProcessFunction / Core.processODS
  -> ODSOutputKafkaProcessFunction
  -> ods high / mid / low kafka
```

## Input Topics
`AccessFlinkMain` 会同时消费 3 个输入 topic：
- high priority
- middle priority
- low priority

对应配置见 `accessConfig*.json`：
- `kafka_input_topic_high`
- `kafka_input_topic_mid`
- `kafka_input_topic_low`

当前生产配置中的 low priority 输入就是上游 Python producer 直接写入的 `map_poi_access`。

## Rate Limiting
每个输入流在进入 `ODSInputProcessFunction` 之前都会通过 `RateLimiter` 限速，再交给 Flink 继续处理。

## Message Normalization
`ODSInputProcessFunction` 的职责：
- 将原始 Kafka JSON 反序列化成 `InputMessage`
- 打上 high / mid / low priority 标签
- 初始化 trace
- 输入异常时写 trace 错误事件，而不是直接让作业崩掉

## Core Processing
`AccessProcessFunction` 本身很薄，核心逻辑在：
- `Core.processODS(inputMessage)`

处理后产出 `MsgInfo`：
- 如果 `inputMessage.is_need_distribute` 为真，会将该标记透传到 `MsgInfo`

新接入 source 时，不能只改 Python producer 或文档。当前代码要求：
- source 常量存在于 `AccessUtil`
- `Core.processODS` 有对应 source / region 分支
- 对应 ODS schema 能从 `content_str` 解析出稳定 raw id

如果 source 未命中 `Core.processODS` 的任何分支，函数会返回 `null`。这种消息不会写 ODS HBase，也不会继续进入标准化。

## ODS HBase Write
大部分静态 source 最终通过 `ODSSource.process` 写 ODS HBase。

主要行为：
- 先把 `content_str` 反序列化为对应 ODS schema
- 通过 schema 的 `provideRawId()` 取得 raw id
- 生成 ODS rowkey：`md5(rawID).substring(0, 5) + "_" + rawID`
- 写入 `ODSContent(originContent, debugInfo, msgInfo)`
- 将 `MsgInfo` 发往 ODS priority topic，供标准化层回读

如果 HBase 中已有相同 `originContent`，`ODSSource` 会记录 `same_content` 并跳过下游输出。仅修改 `version` 不会强制重跑；需要重放时必须确认内容变化或使用专门重刷链路。

## Output Topics
处理后的 `MsgInfo` 会再分别写入：
- `kafka_output_topic_high`
- `kafka_output_topic_mid`
- `kafka_output_topic_low`

当前生产配置中对应：
- `map_poi.ods_high_priority`
- `map_poi.ods_middle_priority`
- `map_poi.ods_low_priority`

## Runtime Characteristics
- 开启 checkpoint，模式为 `EXACTLY_ONCE`
- checkpoint interval 为 1 分钟
- checkpoint timeout 为 20 分钟
- fixed delay restart，最多 3 次
- 作业并行度当前设置为 `180`

## Related Config Keys
- `isTestEnv`
- `kafka_input_cluster`
- `kafka_input_topic_*`
- `kafka_output_cluster`
- `kafka_output_topic_*`
- `hbase_*`

## Related Code
- `src/main/java/com/shopee/map/access/AccessFlinkMain.java`
- `src/main/java/com/shopee/map/access/AccessProcessFunction.java`
- `src/main/java/com/shopee/map/access/ODSInputProcessFunction.java`
- `src/main/java/com/shopee/map/access/ODSOutputKafkaProcessFunction.java`
