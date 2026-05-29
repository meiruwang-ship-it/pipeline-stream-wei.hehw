# AggregateFlinkMainAsync Overview / AggregateFlinkMainAsync 概览

## Purpose / 目的

`AggregateFlinkMainAsync.java` is the main Flink streaming entry point of the aggregate module.

`AggregateFlinkMainAsync.java` 是 aggregate 模块的 Flink 流式任务主入口。

The job consumes control/extension messages from Kafka, reads PP and index data, recalls candidate indexes from ES, prepares similarity requests, runs Python UDF similarity logic, decides whether to bind a PP to an existing index, and writes aggregate results and trace events back to Kafka.

该任务从 Kafka 消费 control/extension 消息，读取 PP 和 index 数据，从 ES 召回候选 index，构造相似度请求，执行 Python UDF 相似度逻辑，判断 PP 是否绑定到已有 index，并将 aggregate 结果和 trace 事件写回 Kafka。

## Main Class / 主入口类

- Java class: `com.shopee.map.aggregate.AggregateFlinkMainAsync`
- Source file: `src/main/java/com/shopee/map/aggregate/AggregateFlinkMainAsync.java`
- Related config holder: `AggregateConfig`
- Config initializer: `Init`
- Kafka helper: `GetFlinkKafkaInteractor`

- Java 类：`com.shopee.map.aggregate.AggregateFlinkMainAsync`
- 源文件：`src/main/java/com/shopee/map/aggregate/AggregateFlinkMainAsync.java`
- 配置承载类：`AggregateConfig`
- 配置初始化类：`Init`
- Kafka 构造辅助类：`GetFlinkKafkaInteractor`

## Runtime Parameters / 运行参数

The job reads command line parameters through Flink `ParameterTool.fromArgs(args)`.

任务通过 Flink `ParameterTool.fromArgs(args)` 读取命令行参数。

Common parameters:

常用参数：

- `--isTestEnv`: `true` means test mode. In test mode the job sets Flink parallelism to `50`.
- `--turnOnCK`: `true` enables checkpointing.
- `--ckTime`: checkpoint interval in minutes. Values below `10` are ignored and the default `30` minutes is used.
- `--udf_sleep`: test/debug parameter used by old UDF timeout experiments. Current default effective value is `0` if parsing fails.
- `--configFile`: aggregate config resource file name, for example `aggregateConfigTestEnv.json` or `aggregateConfigProdEnv.json`.
- `--traceConfigFile`: trace config resource file name, for example `traceConfigTestEnv.json` or `traceConfigProdEnv.json`.
- `--processNumInTenSeconds`: input throttling/control value passed into `InputProcessFunctionNew`. If parsing fails, the effective value becomes `0`.

- `--isTestEnv`：`true` 表示测试环境。测试环境下任务会设置 Flink parallelism 为 `50`。
- `--turnOnCK`：`true` 表示开启 checkpoint。
- `--ckTime`：checkpoint 间隔，单位是分钟。小于 `10` 的值不会生效，会使用默认 `30` 分钟。
- `--udf_sleep`：历史上用于模拟 UDF 超时的测试/调试参数。解析失败时有效值为 `0`。
- `--configFile`：aggregate 配置资源文件名，例如 `aggregateConfigTestEnv.json` 或 `aggregateConfigProdEnv.json`。
- `--traceConfigFile`：trace 配置资源文件名，例如 `traceConfigTestEnv.json` 或 `traceConfigProdEnv.json`。
- `--processNumInTenSeconds`：传入 `InputProcessFunctionNew` 的输入节流/控制参数。解析失败时有效值为 `0`。

Example shape:

示例形式：

```bash
--isTestEnv true \
--turnOnCK true \
--ckTime 30 \
--configFile aggregateConfigTestEnv.json \
--traceConfigFile traceConfigTestEnv.json \
--processNumInTenSeconds 1000
```

Do not put secrets directly into this document. Runtime credentials are owned by environment-specific config files and deployment configuration.

不要在本文档中写入密钥。运行时凭证由不同环境的配置文件和部署配置管理。

## Configuration / 配置

`Init.init(configFile, traceConfigFile)` loads both config files from the application classpath.

`Init.init(configFile, traceConfigFile)` 会从应用 classpath 中加载两个配置文件。

Main config files:

主要配置文件：

- `src/main/resources/aggregateConfigTestEnv.json`
- `src/main/resources/aggregateConfigProdEnv.json`
- `src/main/resources/traceConfigTestEnv.json`
- `src/main/resources/traceConfigProdEnv.json`

Important config groups:

重要配置分组：

- Kafka input: high/mid/low control topics and extension input topic.
- Kafka output: high/mid/low/extension aggregate result topics.
- Trace Kafka: trace topic and bootstrap servers.
- HBase: PP/index storage access configuration.
- ES: region-to-index mapping, ES host/port/user, and `es_recall_size`.
- Milvus/vector: optional vector recall switch and per-region enable map.
- Similarity: similarity threshold, UDF trace switch, and `bypass_udf_model`.
- SG LLM HTTP services: filter-index and similarity endpoints when configured in the active config.

- Kafka 输入：high/mid/low control topic，以及 extension input topic。
- Kafka 输出：high/mid/low/extension aggregate result topic。
- Trace Kafka：trace topic 和 bootstrap servers。
- HBase：PP/index 存储访问配置。
- ES：region 到 index 的映射、ES host/port/user、`es_recall_size`。
- Milvus/vector：可选向量召回开关，以及按 region 控制的 enable map。
- Similarity：相似度阈值、UDF trace 开关、`bypass_udf_model`。
- SG LLM HTTP 服务：当前配置启用时使用的 filter-index 和 similarity endpoint。

## Kafka Inputs / Kafka 输入

The task builds four Kafka consumers through `GetFlinkKafkaInteractor`:

任务通过 `GetFlinkKafkaInteractor` 构造 4 个 Kafka consumer：

- High priority control input: `getHighKafka()`
- Mid priority control input: `getMidKafka()`
- Low priority control input: `getLowKafka()`
- Extension input: `getExtentKafkaInput()`

- 高优先级 control 输入：`getHighKafka()`
- 中优先级 control 输入：`getMidKafka()`
- 低优先级 control 输入：`getLowKafka()`
- 扩展输入：`getExtentKafkaInput()`

All consumers call `setStartFromLatest()`, so the job starts consuming new messages after startup rather than replaying old topic history.

所有 consumer 都调用 `setStartFromLatest()`，因此任务启动后消费新消息，而不是回放 topic 历史数据。

## High-Level Processing Flow / 高层处理流程

1. Initialize Flink streaming and table environments.
2. Parse command line parameters.
3. Initialize trace system and write startup trace events.
4. Load aggregate config and trace config.
5. Create Kafka consumers for high/mid/low/extension inputs.
6. Parse input messages with `InputProcessFunctionNew`.
7. Union all input streams into one `sourceDataFrame`.
8. Read PP data with `RecallPPProcessFunction`.
9. Recall ES candidates asynchronously with `RecallESProcessFunctionAsync`.
10. Adapt async ES results with `RecallESProcessFunctionAsyncAdapter`.
11. Build similarity request rows with `RecallProcessFunction`.
12. Register Python similarity UDFs in Flink Table API.
13. Execute similarity UDF SQL and convert the table result back to a stream.
14. Process similarity output with `SimProcessFunction`.
15. If vector recall is enabled, run the optional Milvus recall and second similarity pass.
16. Split output by priority and write aggregate results to Kafka.
17. Write trace events to trace Kafka.

1. 初始化 Flink streaming 和 table environment。
2. 解析命令行参数。
3. 初始化 trace 系统并写入启动 trace 事件。
4. 加载 aggregate 配置和 trace 配置。
5. 创建 high/mid/low/extension Kafka consumer。
6. 使用 `InputProcessFunctionNew` 解析输入消息。
7. 将所有输入流 union 为统一的 `sourceDataFrame`。
8. 使用 `RecallPPProcessFunction` 读取 PP 数据。
9. 使用 `RecallESProcessFunctionAsync` 异步召回 ES 候选。
10. 使用 `RecallESProcessFunctionAsyncAdapter` 适配异步 ES 结果。
11. 使用 `RecallProcessFunction` 构造相似度请求行。
12. 在 Flink Table API 中注册 Python 相似度 UDF。
13. 执行相似度 UDF SQL，并将 table 结果转回 stream。
14. 使用 `SimProcessFunction` 处理相似度结果。
15. 如果开启向量召回，则执行可选的 Milvus 召回和第二轮相似度流程。
16. 按优先级拆分输出，并将 aggregate 结果写入 Kafka。
17. 将 trace 事件写入 trace Kafka。

## Recall and Similarity / 召回与相似度

ES recall is asynchronous:

ES 召回是异步执行的：

- Operator: `RecallESProcessFunctionAsync`
- Flink API: `AsyncDataStream.orderedWait`
- Timeout: `45` seconds
- Async capacity: `100`

- 算子：`RecallESProcessFunctionAsync`
- Flink API：`AsyncDataStream.orderedWait`
- 超时时间：`45` 秒
- 异步容量：`100`

The first similarity pass is built by `RecallProcessFunction(isTestEnv, config, true, false)`.

第一轮相似度输入由 `RecallProcessFunction(isTestEnv, config, true, false)` 构造。

Python UDFs registered by the job:

任务注册的 Python UDF：

- `cal_similarity_batch_udf`
- `cal_similarity_batch_udf_bypass_model`

When `config.bypass_udf_model` is true, the SQL calls `cal_similarity_batch_udf_bypass_model`; otherwise it calls `cal_similarity_batch_udf`.

当 `config.bypass_udf_model` 为 true 时，SQL 调用 `cal_similarity_batch_udf_bypass_model`；否则调用 `cal_similarity_batch_udf`。

The UDF is applied only to supported regions in the SQL expression. Unsupported regions produce an empty similarity result string.

SQL 表达式只对支持的 region 调用 UDF。不支持的 region 会产生空的相似度结果字符串。

## Optional Vector Recall / 可选向量召回

If `config.enable_vector` is true, the job runs an extra vector recall path after the first similarity result:

如果 `config.enable_vector` 为 true，任务会在第一轮相似度结果之后额外执行向量召回流程：

1. `RecallMilvusProcessFunction`
2. `RecallProcessFunction(isTestEnv, config, false, true)`
3. Second Table API similarity SQL
4. `SimProcessFunction(isTestEnv, config, false, true)`

This path supplements ES recall with Milvus/vector candidates for enabled regions.

该流程用于为开启向量召回的 region 补充 Milvus/vector 候选。

## Outputs / 输出

The final `resultStream` is split into Kafka output streams:

最终的 `resultStream` 会拆分为多个 Kafka 输出流：

- High priority result: `OutputKafkaProcessFunction(AggregateConst.highLabel)`
- Mid priority result: `OutputKafkaProcessFunction(AggregateConst.midLabel)`
- Low priority result: `OutputKafkaProcessFunction(AggregateConst.lowLable)`
- Extension result: `OutputKafkaProcessFunction(AccessUtil.statLable)`
- Trace result: `OutputKafkaForTraceFunction(AggregateConst.lowLable)`

- 高优先级结果：`OutputKafkaProcessFunction(AggregateConst.highLabel)`
- 中优先级结果：`OutputKafkaProcessFunction(AggregateConst.midLabel)`
- 低优先级结果：`OutputKafkaProcessFunction(AggregateConst.lowLable)`
- 扩展结果：`OutputKafkaProcessFunction(AccessUtil.statLable)`
- Trace 结果：`OutputKafkaForTraceFunction(AggregateConst.lowLable)`

Sink parallelism in the current code:

当前代码中的 sink parallelism：

- High/mid/low output Kafka: `10`
- Extension output Kafka: `60`
- Trace Kafka: `64`

- high/mid/low 输出 Kafka：`10`
- extension 输出 Kafka：`60`
- trace Kafka：`64`

## Checkpointing / Checkpoint

Checkpointing is controlled by `--turnOnCK`.

Checkpoint 由 `--turnOnCK` 控制。

When enabled, the code uses:

开启后代码使用：

- Checkpointing mode: `CheckpointingMode.AT_LEAST_ONCE`
- Default interval: `30` minutes
- Configurable interval: `--ckTime`, effective only when the parsed value is at least `10`
- Checkpoint timeout: half of the checkpoint interval

- Checkpoint 模式：`CheckpointingMode.AT_LEAST_ONCE`
- 默认间隔：`30` 分钟
- 可配置间隔：`--ckTime`，解析值至少为 `10` 时才生效
- Checkpoint timeout：checkpoint 间隔的一半

Note: the source comment mentions exactly-once semantics, but the actual code uses `AT_LEAST_ONCE`.

注意：源码注释里提到 exactly-once，但实际代码使用的是 `AT_LEAST_ONCE`。

## Python Runtime / Python 运行时

The job configures Python runtime through Flink Table config:

任务通过 Flink Table config 配置 Python 运行时：

- `python.archives`
- `python.client.executable`
- `python.executable`
- `python.files`

- `python.archives`
- `python.client.executable`
- `python.executable`
- `python.files`

The current code points these options to HDFS-hosted Python 3.9 runtime and package archives. Deployment must ensure the Flink cluster can access these HDFS paths.

当前代码将这些选项指向 HDFS 上的 Python 3.9 runtime 和依赖包 archive。部署时需要确保 Flink 集群可以访问这些 HDFS 路径。

## Operational Notes / 运行注意事项

- The job consumes Kafka from latest offset on startup.
- `configFile` and `traceConfigFile` must be available as classpath resources.
- Startup trace events include command line args, config file names, and serialized config snapshots.
- ES recall size is configured by `es_recall_size`.
- For SG LLM behavior, check SG-specific events such as filter-index request/response, similarity request/response, and bind decision in trace logs.
- Do not commit secrets or raw credentials into agent documents.

- 任务启动时从 Kafka latest offset 开始消费。
- `configFile` 和 `traceConfigFile` 必须能作为 classpath resource 被读取。
- 启动 trace 会记录命令行参数、配置文件名和序列化后的配置快照。
- ES 召回数量由 `es_recall_size` 配置控制。
- 对于 SG LLM 行为，需要在 trace 中重点查看 filter-index request/response、similarity request/response、bind decision 等事件。
- 不要把密钥或原始凭证写入 agent 文档。
