# Trace Integration / Trace 集成

## Purpose / 作用

Trace records the internal processing path of aggregate messages, including input validation, HBase read, ES recall, UDF request/result, binding decision, output routing, and errors.

Trace 用于记录 aggregate 消息的内部处理路径，包括输入校验、HBase 读取、ES 召回、UDF 请求/结果、绑定决策、输出路由和异常。

Most debugging of aggregate behavior starts from `trace_id` and the events stored in `TraceMsg.event_list`.

大多数 aggregate 行为排查都从 `trace_id` 和 `TraceMsg.event_list` 中的事件开始。

## Main Classes / 主要类

- `TraceMsg`: trace data object and direct Kafka writer.
- `TraceEvent`: individual event item inside `event_list`.
- `TraceConfig`: minimal trace config holder for trace Kafka server/topic.
- `AggregateMessage`: carries a `traceMessage` through the aggregate pipeline.
- `OutputKafkaProcessFunction`: final output step that calls `traceMessage.writeEvents()`.
- `OutputKafkaForTraceFunction`: declared in main, but currently disabled by an immediate `return`.

- `TraceMsg`：trace 数据对象和直接 Kafka writer。
- `TraceEvent`：`event_list` 中的单个事件。
- `TraceConfig`：trace Kafka server/topic 的轻量配置类。
- `AggregateMessage`：在 aggregate pipeline 中携带 `traceMessage`。
- `OutputKafkaProcessFunction`：最终输出步骤，会调用 `traceMessage.writeEvents()`。
- `OutputKafkaForTraceFunction`：main 中声明了该函数，但当前代码中直接 `return`，实际禁用。

## Trace Object Lifecycle / Trace 对象生命周期

Startup:

启动阶段：

1. `AggregateFlinkMainAsync` calls `TraceMsg.InitTrace(isTestEnv)`.
2. It creates `TraceMsg.newAggregateTraceMsg()`.
3. It writes startup events such as arguments and config file names.

1. `AggregateFlinkMainAsync` 调用 `TraceMsg.InitTrace(isTestEnv)`。
2. 创建 `TraceMsg.newAggregateTraceMsg()`。
3. 写入启动事件，例如运行参数和配置文件名。

Per message:

单条消息阶段：

1. `InputProcessFunctionNew` builds `AggregateMessage`.
2. `AggregateMessage.traceMessage` flows through every operator.
3. Each operator appends events by calling `traceMsg.addEvent(type, msg)`.
4. Error codes are accumulated in `traceMsg.error_code_set`.
5. At the end, output logic calls `writeEvents()`.

1. `InputProcessFunctionNew` 构造 `AggregateMessage`。
2. `AggregateMessage.traceMessage` 会流经每个算子。
3. 每个算子通过 `traceMsg.addEvent(type, msg)` 追加事件。
4. 错误码累积在 `traceMsg.error_code_set`。
5. 处理结束时，输出逻辑调用 `writeEvents()`。

## Active Write Path / 当前有效写入路径

`TraceMsg.writeEvents()`:

`TraceMsg.writeEvents()` 会：

1. Set `end_time`.
2. Serialize the current trace object through `getEventsJson()`.
3. Send it to Kafka using `sendToKafka(trace_id, msg)`.

1. 设置 `end_time`。
2. 通过 `getEventsJson()` 序列化当前 trace 对象。
3. 使用 `sendToKafka(trace_id, msg)` 写入 Kafka。

Important current-code nuance:

当前代码的重要细节：

- `AggregateFlinkMainAsync` declares `traceKafkaOutputStream` and a trace sink.
- But `OutputKafkaForTraceFunction.flatMap()` immediately returns.
- Therefore, the active trace output is direct `TraceMsg.writeEvents()`, not the Flink trace sink.

- `AggregateFlinkMainAsync` 声明了 `traceKafkaOutputStream` 和 trace sink。
- 但 `OutputKafkaForTraceFunction.flatMap()` 当前直接 `return`。
- 因此，当前真正有效的 trace 输出是直接调用 `TraceMsg.writeEvents()`，不是 Flink trace sink。

This explains why changing only `OutputKafkaForTraceFunction` or its sink may not affect trace writes unless the immediate return is removed.

这解释了为什么只修改 `OutputKafkaForTraceFunction` 或其 sink，可能不会影响 trace 写入，除非移除当前的直接 `return`。

## Trace Kafka / Trace Kafka

Trace Kafka target fields:

Trace Kafka 目标字段：

- `kafka_trace_server`
- `kafka_trace_topic_high`

`TraceMsg` maintains a static Kafka producer for trace writes.

`TraceMsg` 维护一个静态 Kafka producer 用于 trace 写入。

`GetFlinkKafkaInteractor.getTraceKafka()` also creates a Flink Kafka producer for the declared trace sink. In the current main path, that sink receives no data because `OutputKafkaForTraceFunction` returns immediately.

`GetFlinkKafkaInteractor.getTraceKafka()` 也会为 main 中声明的 trace sink 创建 Flink Kafka producer。但在当前主路径中，由于 `OutputKafkaForTraceFunction` 直接返回，该 sink 不会收到数据。

## POI Platform Notification / POI Platform 通知

`TraceMsg` also owns a second Kafka producer for POI platform notification.

`TraceMsg` 还维护第二个 Kafka producer，用于 POI platform 通知。

`OutputKafkaProcessFunction` sends a `MsgToPoiPlatform` when:

`OutputKafkaProcessFunction` 会在以下条件下发送 `MsgToPoiPlatform`：

- the PP source is POI platform;
- aggregate reaches output processing.

- PP 的 source 是 POI platform；
- aggregate 已经进入输出处理。

Related config fields:

相关配置字段：

- `kafka_to_poi_platform_server`
- `kafka_to_poi_platform`

## Key Fields / 关键字段

Common fields to inspect in trace logs:

trace 日志中常看字段：

- `trace_id`
- `version`
- `producer`
- `priority`
- `region`
- `pp_id`
- `ods_id`
- `raw_address`
- `formatted_address`
- `index_id`
- `has_error`
- `error_code_set`
- `event_list`
- `input_process_time`
- `recall_pp_time`
- `query_es_time`
- `recall_process_time`
- `call_udf_time`
- `sim_process_time`
- `total_time`

## Error Codes / 错误码

Aggregate error/status codes are mainly declared in `AggregateConst`.

Aggregate 错误码/状态码主要定义在 `AggregateConst`。

Common codes:

常见 code：

- `check_message_producer_failed`
- `input_process_exception`
- `recall_pp_exception`
- `pp_not_found_in_hive`
- `es_query_exception`
- `es_query_timeout`
- `es_query_failed_shards`
- `prepare_cal_similarity_json_exception`
- `calculate_similarity_exception`
- `udf_has_error_not_bind_index`
- `bind_to_existed_index`
- `as_new_index`

## Configuration / 配置管理

Trace config resources:

Trace 配置资源：

- `traceConfigTestEnv.json`
- `traceConfigProdEnv.json`

`Init.init(configFile, traceConfigFile)` loads `TraceConfig` and assigns it into `Init.config.traceConfig`.

`Init.init(configFile, traceConfigFile)` 会加载 `TraceConfig`，并将其赋给 `Init.config.traceConfig`。

`TraceMsg.InitTrace(isTestEnv)` also loads trace configuration by environment. This means startup order and static state matter: if `TraceMsg.config` is already initialized, `InitTrace()` returns without reloading.

`TraceMsg.InitTrace(isTestEnv)` 也会按环境加载 trace 配置。这意味着启动顺序和静态状态很重要：如果 `TraceMsg.config` 已初始化，`InitTrace()` 会直接返回，不再重新加载。

Do not put literal Kafka credentials in this document. If refactoring trace config, keep credentials in secure config/deployment systems.

不要在本文档中写入真实 Kafka 凭证。如果后续重构 trace 配置，应把凭证保留在安全配置或部署系统中。

## Debug Events by Stage / 按阶段查看事件

Input:

输入：

- `message_producer_check_succeed`
- `message_producer_check_failed`
- `extent_only_need_std`
- `transform_input_msg_exception`

HBase:

HBase：

- `read_pp_table`
- `pp_found`
- `pp_not_found`
- `hbase_table_in_cache`
- `hbase_table_not_in_cache`

ES:

ES：

- `es_query_async`
- `recall_es_async_request`
- `es_send_async_request_time`
- `es_query_async_took`
- `es_recall_data_len`
- `es_recall_no_data`
- `es_async_query_exception`

UDF and binding:

UDF 和绑定：

- `data_to_udf_pp`
- `data_to_udf_es`
- `to_call_udf`
- `similarity_result_not_empty`
- `similarity_result_simple_after_sorted`
- `max_score_index_found_key`
- `max_score_lower_than_threshold`
- `bind_to_index`

Output:

输出：

- `can_send_to_kafka_topic`
- `can_send_to_kafka_data`
- `send_data_to_kafka`
- `send_msg_to_poi_platform`

## Operational Notes / 运行注意事项

- `writeEvents()` serializes the current `event_list`; it does not clear the list after sending.
- Some error paths write trace immediately before the final output step.
- Startup trace records serialized config snapshots; avoid adding sensitive information to docs or ad hoc trace event values.
- When trace is missing in Kibana, first confirm whether the code path reached `TraceMsg.writeEvents()`, not only whether the Flink trace sink exists.

- `writeEvents()` 会序列化当前 `event_list`；发送后不会清空该列表。
- 部分异常路径会在最终输出之前立即写 trace。
- 启动 trace 会记录序列化后的配置快照；不要把敏感信息加入文档或临时 trace event。
- 如果 Kibana 中缺失 trace，首先确认代码路径是否执行到 `TraceMsg.writeEvents()`，不要只看 Flink trace sink 是否存在。
