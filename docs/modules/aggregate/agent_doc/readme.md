# Aggregate Agent Docs / Aggregate Agent 文档

This directory is used to document the main structure and behavior of the aggregate module.

该目录用于记录 aggregate 模块的主要代码结构和业务行为。

Its purpose is to provide a stable knowledge base for agents working on this project, including:

该目录的目标是为参与该工程的 agent 提供一个稳定的知识库，主要包括：

- The main code structure of the aggregate module.
- The responsibilities of important classes and processing stages.
- The data flow between input, recall, filtering, similarity, binding, and output.
- Key assumptions, edge cases, and operational notes discovered during investigation.

- aggregate 模块的主要代码结构。
- 关键类和处理阶段的职责。
- input、recall、filtering、similarity、binding、output 之间的数据流。
- 调研过程中发现的重要假设、边界情况和运行说明。

These documents are intended to support continuous iteration by agents. As the project evolves, agents can update this directory with newly understood module behavior, debugging conclusions, and implementation notes, so future changes can build on shared engineering context instead of rediscovering the same details repeatedly.

这些文档用于支持 agent 对工程进行持续迭代。随着项目演进，agent 可以把新理解的模块行为、调试结论和实现说明沉淀到该目录中，让后续修改建立在共享的工程上下文之上，而不是反复重新理解同样的细节。

## Documents / 文档列表

- `aggregate_flink_main_async.md`: high-level runtime, parameters, configuration, and processing flow of `AggregateFlinkMainAsync`.
- `kafka.md`: Kafka input/output/trace topic usage, producer/consumer construction, and routing.
- `hbase.md`: HBase read/write responsibilities, table config ownership, and current aggregate usage.
- `elasticsearch.md`: ES client initialization, region-to-index mapping, recall request construction, and error handling.
- `udf.md`: Python UDF runtime, similarity request/response flow, binding decision, and region behavior.
- `trace.md`: trace object lifecycle, write path, Kafka output behavior, and debugging notes.

- `aggregate_flink_main_async.md`：`AggregateFlinkMainAsync` 的高层运行方式、参数、配置和处理流程。
- `kafka.md`：Kafka 输入/输出/trace topic 的使用方式、producer/consumer 构造和路由。
- `hbase.md`：HBase 读写职责、表配置归属，以及 aggregate 当前实际使用方式。
- `elasticsearch.md`：ES client 初始化、region 到 index 映射、召回请求构造和异常处理。
- `udf.md`：Python UDF 运行环境、相似度请求/结果流程、绑定决策和 region 行为。
- `trace.md`：trace 对象生命周期、写入路径、Kafka 输出行为和调试注意事项。
