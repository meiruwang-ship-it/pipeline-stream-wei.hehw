# Kafka

## 中文

control 模块通过 `GetFlinkKafkaInteractor` 统一创建 Kafka source 和 sink。它按业务来源和优先级拆分 topic，主要包括 standard 输入、aggregate 输入、datamining 输入、aggregate 输出和 distribute 输出。

文档只描述配置字段和使用方式，不记录真实 broker、topic、账号或密码。

## 输入 Topic

### Standard 输入

standard 输入按优先级拆分为 high / mid / low：

- high：`kafka_source_standard_*_high`
- mid：`kafka_source_standard_*_mid`
- low：`kafka_source_standard_*_low`

`Control.java` 会分别读取三路数据，使用 `PriorityFunction(priority, ControlConst.standardLabel, isTestEnv)` 解析消息，并 union 成一个 standard 流。

消费者启动位置：

- standard high / mid / low 当前均使用 `setStartFromLatest()`。

### Aggregate 输入

aggregate 输入同样按 high / mid / low 拆分：

- high：`kafka_source_aggregate_*_high`
- mid：`kafka_source_aggregate_*_mid`
- low：`kafka_source_aggregate_*_low`

`ControlAggregateProcess.aggregateProcess(...)` 读取三路 aggregate 输入，使用 `PriorityFunction(priority, ControlConst.aggregateLabel, isTestEnv)` 解析消息。

消费者启动位置：

- aggregate high / mid / low 当前均使用 `setStartFromLatest()`。

### Datamining 输入

datamining 输入通过 `getDataminingKafka()` 创建 `KafkaSource<String>`，使用字段：

- `kafka_source_datamining_topic`
- `kafka_source_datamining_bootstrap_servers`
- `kafka_source_datamining_group_id`
- `kafka_source_datamining_sasl_*`

datamining source 使用 `OffsetsInitializer.latest()`。

## 输出 Topic

### 输出到 Aggregate

control-to-aggregate 输出按 high / mid / low 拆分：

- high：`kafka_output_control_aggregate_*_high`
- mid：`kafka_output_control_aggregate_*_mid`
- low：`kafka_output_control_aggregate_*_low`

`OutputToAggregateTag` 会根据消息 priority 分流到对应 side output，然后 `Control.java` 连接对应 Kafka sink。

输出前会写 trace 事件：

- `OUTPUT_TO_AGGREGATE`

Kafka producer 当前设置了较大的 `max.request.size`，用于承载较大的控制消息。

### 输出到 Distribute

control-to-distribute 输出按 high / low 拆分：

- high：`kafka_output_control_distribute_*_high`
- low：`kafka_output_control_distribute_*_low`

`OutputToDistributeTag` 会将 high priority 输出到 high side output，将 mid / low priority 都输出到 low side output。

输出前会写 trace 事件：

- `OUTPUT_TO_DISTRIBUTE`

## SASL 配置

`GetFlinkKafkaInteractor.kafkaSasl(...)` 会设置：

- `security.protocol`
- `sasl.mechanism`
- `sasl.jaas.config`

这些值来自 `ControlConfig` 中对应的 SASL 字段。

注意：`Control.java` 中 distribute sink 存在一段直接设置 SASL properties 的代码。后续维护时建议把这部分也收敛到 `GetFlinkKafkaInteractor` 或 `ControlConfig`，避免主流程中出现硬编码运行环境信息。

## English

The control module creates Kafka sources and sinks through `GetFlinkKafkaInteractor`. Topics are separated by source type and priority, mainly covering standard input, aggregate input, datamining input, aggregate output, and distribute output.

This document records config field names and behavior only. It does not include real brokers, topics, usernames, or passwords.

## Input Topics

### Standard Input

Standard input is split into high / mid / low priorities:

- High: `kafka_source_standard_*_high`
- Mid: `kafka_source_standard_*_mid`
- Low: `kafka_source_standard_*_low`

`Control.java` reads all three streams, parses them with `PriorityFunction(priority, ControlConst.standardLabel, isTestEnv)`, and unions them into one standard stream.

Consumer start position:

- Standard high / mid / low currently use `setStartFromLatest()`.

### Aggregate Input

Aggregate input is also split into high / mid / low priorities:

- High: `kafka_source_aggregate_*_high`
- Mid: `kafka_source_aggregate_*_mid`
- Low: `kafka_source_aggregate_*_low`

`ControlAggregateProcess.aggregateProcess(...)` reads all three streams and parses them with `PriorityFunction(priority, ControlConst.aggregateLabel, isTestEnv)`.

Consumer start position:

- Aggregate high / mid / low currently use `setStartFromLatest()`.

### Datamining Input

Datamining input is created by `getDataminingKafka()` as a `KafkaSource<String>` with these config fields:

- `kafka_source_datamining_topic`
- `kafka_source_datamining_bootstrap_servers`
- `kafka_source_datamining_group_id`
- `kafka_source_datamining_sasl_*`

The datamining source starts from `OffsetsInitializer.latest()`.

## Output Topics

### Output To Aggregate

Control-to-aggregate output is split into high / mid / low:

- High: `kafka_output_control_aggregate_*_high`
- Mid: `kafka_output_control_aggregate_*_mid`
- Low: `kafka_output_control_aggregate_*_low`

`OutputToAggregateTag` routes messages by priority to side outputs, and `Control.java` connects each side output to the corresponding Kafka sink.

Before output, trace event `OUTPUT_TO_AGGREGATE` is written.

The producer uses an enlarged `max.request.size` for larger control messages.

### Output To Distribute

Control-to-distribute output is split into high / low:

- High: `kafka_output_control_distribute_*_high`
- Low: `kafka_output_control_distribute_*_low`

`OutputToDistributeTag` routes high priority to high output and routes both mid and low priorities to low output.

Before output, trace event `OUTPUT_TO_DISTRIBUTE` is written.

## SASL Configuration

`GetFlinkKafkaInteractor.kafkaSasl(...)` sets:

- `security.protocol`
- `sasl.mechanism`
- `sasl.jaas.config`

Values are read from the corresponding SASL fields in `ControlConfig`.

Note: `Control.java` currently has a direct SASL properties block for distribute sinks. Future changes should move this logic into `GetFlinkKafkaInteractor` or `ControlConfig` to keep runtime configuration out of the main pipeline.
