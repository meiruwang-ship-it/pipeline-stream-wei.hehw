# Control Flink Main

## 中文

control 模块的生产主入口是 `Control.java`。`ControlFlinkMain.java` 当前更像一个 side output 行为验证用的 demo，不是主生产链路。

## 运行参数

`Control.main` 从命令行读取两个参数：

- `isTestEnv`：是否使用测试环境配置。传入 `"true"` 时加载测试配置，否则加载生产配置。
- `global_parallelism`：Flink 全局并行度，最终传给 `env.setParallelism(...)`。

配置通过 `ControlConfig.getInstance(isTestEnv)` 加载：

- 测试环境：`controlConfigTestEnv.json`
- 生产环境：`controlConfig.json`

配置对象会通过 `env.getConfig().setGlobalJobParameters(controlConfig)` 注入 Flink runtime，供下游 function 在 `open()` 阶段读取。

## Flink 运行设置

`Control.java` 中的主要运行设置：

- checkpoint mode：`AT_LEAST_ONCE`
- checkpoint interval：当前代码硬编码为 5 分钟。
- checkpoint timeout：当前代码硬编码为 5 分钟。
- restart strategy：固定延迟重启，最多 3 次，每次间隔 30 秒。
- parallelism：由第二个运行参数决定。

注意：`ControlConfig` 中存在 `flink_checkpoint_intervel` 字段，`ControlFlinkMain.java` 会读取该字段，但当前生产入口 `Control.java` 使用的是硬编码 checkpoint interval。后续如果希望完全配置化，需要同步调整主入口。

## 顶层流程

control 任务负责接收上游标准化、聚合和数据挖掘消息，转换成 aggregate 或 fusion 可以消费的控制消息，并在 fusion 成功后更新关系表和发送分发消息。

高层流程如下：

1. 初始化 Flink 环境、checkpoint、restart strategy 和 `ControlConfig`。
2. 通过 `GetFlinkKafkaInteractor` 创建 Kafka source / sink。
3. 读取 standard high / mid / low 三类输入，统一解析成 `ControlMessage`。
4. 通过 `StandardOutputTag` 按 `standard_info.message_type` 拆分成不同业务场景。
5. 读取 aggregate high / mid / low 三类输入，进入 `ControlAggregateProcess`。
6. 读取 datamining 输入，进入 `ControlDataminingProcess`。
7. 将需要 fusion 的流 union 后调用 `FusionRichMapFunction`。
8. fusion 成功后通过 `HbaseWriteFunction` 更新 pp-index、index-pp、index-index 等关系。
9. 根据结果输出到 distribute 或重新输出到 aggregate。

## 主要输出

control 有两类主要下游输出：

- aggregate 输出：使用 control-to-aggregate high / mid / low Kafka sink。
- distribute 输出：使用 control-to-distribute high / low Kafka sink。当前代码将 mid 和 low 都归入 low 输出。

## English

The production entry point of the control module is `Control.java`. `ControlFlinkMain.java` is currently closer to a side-output demo and should not be treated as the production main pipeline.

## Runtime Arguments

`Control.main` reads two command-line arguments:

- `isTestEnv`: whether to load the test configuration. `"true"` means test config, otherwise production config.
- `global_parallelism`: global Flink parallelism passed to `env.setParallelism(...)`.

Configuration is loaded by `ControlConfig.getInstance(isTestEnv)`:

- Test: `controlConfigTestEnv.json`
- Production: `controlConfig.json`

The config object is injected through `env.getConfig().setGlobalJobParameters(controlConfig)`, so downstream functions can read it during `open()`.

## Flink Runtime Settings

Main settings in `Control.java`:

- Checkpoint mode: `AT_LEAST_ONCE`
- Checkpoint interval: currently hard-coded to 5 minutes.
- Checkpoint timeout: currently hard-coded to 5 minutes.
- Restart strategy: fixed-delay restart, 3 attempts, 30 seconds delay.
- Parallelism: controlled by the second runtime argument.

Note: `ControlConfig` contains `flink_checkpoint_intervel`, and `ControlFlinkMain.java` reads this field. However, the production entry point currently uses a hard-coded checkpoint interval. If checkpoint timing should be fully config-driven, update `Control.java`.

## Top-Level Pipeline

The control job receives messages from standardization, aggregate, and datamining sources. It converts them into control messages for aggregate or fusion, updates relationship tables after fusion, and emits messages for downstream distribute or aggregate jobs.

Top-level steps:

1. Initialize Flink environment, checkpointing, restart strategy, and `ControlConfig`.
2. Create Kafka sources and sinks through `GetFlinkKafkaInteractor`.
3. Read standard high / mid / low inputs and parse them into `ControlMessage`.
4. Split standard messages by `standard_info.message_type` through `StandardOutputTag`.
5. Read aggregate high / mid / low inputs through `ControlAggregateProcess`.
6. Read datamining input through `ControlDataminingProcess`.
7. Union all streams that need fusion and call `FusionRichMapFunction`.
8. Update pp-index, index-pp, and index-index relationships through `HbaseWriteFunction`.
9. Emit results to distribute or send follow-up messages back to aggregate.

## Main Outputs

The control job has two main output groups:

- Aggregate output: control-to-aggregate high / mid / low Kafka sinks.
- Distribute output: control-to-distribute high / low Kafka sinks. The current code routes both mid and low priorities to the low output.
