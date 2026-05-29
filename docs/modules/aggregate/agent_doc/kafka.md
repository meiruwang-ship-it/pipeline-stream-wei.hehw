# Kafka Integration / Kafka 集成

## Purpose / 作用

Kafka is the main transport layer for aggregate input, aggregate output, and trace-related side effects.

Kafka 是 aggregate 模块的主要消息通道，承担输入、输出，以及部分 trace/通知类副作用。

In `AggregateFlinkMainAsync`, Kafka is used in three places:

在 `AggregateFlinkMainAsync` 中，Kafka 主要有三类用途：

- Consume high/mid/low control messages and extension messages.
- Publish aggregate results to high/mid/low/extension result topics.
- Publish trace events through `TraceMsg.writeEvents()` and, for POI platform cases, publish notification messages.

- 消费 high/mid/low control 消息和 extension 消息。
- 将 aggregate 处理结果写入 high/mid/low/extension 结果 topic。
- 通过 `TraceMsg.writeEvents()` 写入 trace 事件；对 POI platform 场景，还会发送处理通知。

## Main Classes / 主要类

- `AggregateFlinkMainAsync`: wires Kafka sources and sinks into the Flink job.
- `GetFlinkKafkaInteractor`: builds Flink Kafka consumers/producers from `AggregateConfig`.
- `InputProcessFunctionNew`: parses Kafka input strings into `AggregateMessage`.
- `OutputKafkaProcessFunction`: emits final aggregate output by priority and triggers trace write.
- `TraceMsg`: owns direct Kafka producers for trace and POI platform notification.

- `AggregateFlinkMainAsync`：把 Kafka source/sink 接入 Flink 任务。
- `GetFlinkKafkaInteractor`：基于 `AggregateConfig` 构造 Flink Kafka consumer/producer。
- `InputProcessFunctionNew`：把 Kafka 输入字符串解析为 `AggregateMessage`。
- `OutputKafkaProcessFunction`：按 priority 输出最终 aggregate 结果，并触发 trace 写入。
- `TraceMsg`：维护直接写 trace 和 POI platform 通知的 Kafka producer。

## Input Topics / 输入 Topic

The job creates four consumers:

任务会创建 4 个 consumer：

- `getHighKafka()` for high-priority control input.
- `getMidKafka()` for mid-priority control input.
- `getLowKafka()` for low-priority control input.
- `getExtentKafkaInput()` for extension/stat input.

- `getHighKafka()`：高优先级 control 输入。
- `getMidKafka()`：中优先级 control 输入。
- `getLowKafka()`：低优先级 control 输入。
- `getExtentKafkaInput()`：extension/stat 输入。

All four consumers use `SimpleStringSchema` and are started with `setStartFromLatest()` in `AggregateFlinkMainAsync`.

四个 consumer 都使用 `SimpleStringSchema`，并在 `AggregateFlinkMainAsync` 中调用 `setStartFromLatest()`。

This means a restarted job consumes messages produced after startup. It does not replay topic history unless the code or deployment changes the startup offset policy.

这意味着任务重启后默认消费启动之后的新消息，不会回放 topic 历史，除非代码或部署层修改 offset 策略。

`InputProcessFunctionNew` performs basic validation:

`InputProcessFunctionNew` 会做基础校验：

- It builds `AggregateMessage(inputMsg, priority)`.
- It accepts only messages whose producer is `CONTROL` or `STANDARD`.
- It marks `check_message_producer_failed` when producer validation fails.
- It skips processing when `debug_info.extra_info.extent_only_need_std` is `yes`.
- It can throttle input based on `processNumInTenSeconds`.

- 构造 `AggregateMessage(inputMsg, priority)`。
- 只接受 producer 为 `CONTROL` 或 `STANDARD` 的消息。
- producer 校验失败时标记 `check_message_producer_failed`。
- 当 `debug_info.extra_info.extent_only_need_std` 为 `yes` 时跳过 aggregate 后续处理。
- 可以根据 `processNumInTenSeconds` 做输入节流。

## Output Topics / 输出 Topic

Final output is split by `AggregateMessage.priority`:

最终输出按 `AggregateMessage.priority` 拆分：

- `high` -> `kafka_output_topic_high`
- `mid` -> `kafka_output_topic_mid`
- `low` -> `kafka_output_topic_low`
- `stat`/extension -> `kafka_output_topic_extent`

- `high` -> `kafka_output_topic_high`
- `mid` -> `kafka_output_topic_mid`
- `low` -> `kafka_output_topic_low`
- `stat`/extension -> `kafka_output_topic_extent`

Current sink parallelism:

当前 sink parallelism：

- high/mid/low result sinks: `10`
- extension result sink: `60`
- trace sink declared in main: `64`

- high/mid/low 结果 sink：`10`
- extension 结果 sink：`60`
- main 中声明的 trace sink：`64`

`OutputKafkaProcessFunction` only emits output when its configured priority equals the message priority. It does not emit aggregate result messages for `TestAGGModule`.

`OutputKafkaProcessFunction` 只有在函数配置的 priority 与消息 priority 一致时才输出。对于 `TestAGGModule`，不会发送 aggregate 结果消息。

## Trace Kafka Nuance / Trace Kafka 细节

`AggregateFlinkMainAsync` creates `traceKafkaOutputStream` and a trace Kafka sink, but the current `OutputKafkaForTraceFunction.flatMap()` returns immediately.

`AggregateFlinkMainAsync` 中创建了 `traceKafkaOutputStream` 和 trace Kafka sink，但当前 `OutputKafkaForTraceFunction.flatMap()` 会直接 `return`。

So the active trace write path is not this Flink trace sink. The active path is explicit calls to `TraceMsg.writeEvents()`, for example in `OutputKafkaProcessFunction` and error/startup paths.

因此，当前真正生效的 trace 写入路径不是这个 Flink trace sink，而是代码中显式调用 `TraceMsg.writeEvents()`，例如最终输出的 `OutputKafkaProcessFunction`、启动流程和异常流程。

This distinction matters when debugging missing trace records.

排查 trace 缺失时，这一点非常关键。

## Configuration / 配置管理

Kafka config fields live in `AggregateConfig` and are loaded by `Init.init(configFile, traceConfigFile)`.

Kafka 配置字段位于 `AggregateConfig`，由 `Init.init(configFile, traceConfigFile)` 加载。

Input fields:

输入字段：

- `kafka_input_control_bootstrap_servers_high`
- `kafka_input_control_topic_high`
- `kafka_input_control_cg_high`
- `kafka_input_control_max_poll_records_high`
- The same mid/low field groups.
- `kafka_input_extent_bootstrap_servers`
- `kafka_input_extent_topic`
- `kafka_input_extent_cg`
- `kafka_input_extent_max_poll_records`

Output fields:

输出字段：

- `kafka_output_bootstrap_servers`
- `kafka_output_topic_high`
- `kafka_output_topic_mid`
- `kafka_output_topic_low`
- `kafka_output_topic_extent`

Security fields:

安全字段：

- `kafka_security_protocol`
- `kafka_sasl_mechanism`
- `kafka_sasl_jaas_config`

Trace fields:

Trace 字段：

- `kafka_trace_server`
- `kafka_trace_topic_high`
- `kafka_to_poi_platform_server`
- `kafka_to_poi_platform`

Do not copy literal credentials into docs. Keep values in environment-specific config and deployment systems.

不要把真实凭证写入文档。具体值应保留在环境配置和部署系统中。

## Operational Notes / 运行注意事项

- Input consumers use latest offset on startup.
- Output producers in `AggregateFlinkMainAsync` use the shared `kafka_output_bootstrap_servers`.
- `GetFlinkKafkaInteractor` also has per-priority output producer helpers, but the async main currently creates output producers directly.
- The trace producer helper sets `delivery.timeout.ms` to `300000`.
- `OutputKafkaProcessFunction` writes trace before emitting aggregate output.
- POI platform notification is sent from `OutputKafkaProcessFunction` when the PP source is POI platform.

- 输入 consumer 启动时从 latest offset 开始。
- `AggregateFlinkMainAsync` 中的输出 producer 使用共享的 `kafka_output_bootstrap_servers`。
- `GetFlinkKafkaInteractor` 也有按优先级创建输出 producer 的方法，但 async 主入口当前是直接创建输出 producer。
- trace producer helper 设置了 `delivery.timeout.ms=300000`。
- `OutputKafkaProcessFunction` 会先写 trace，再输出 aggregate 结果。
- 当 PP source 是 POI platform 时，`OutputKafkaProcessFunction` 会发送 POI platform 通知。
