# Control Agent Documentation

## 中文

`agent_doc` 目录用于沉淀 control 模块的工程结构、运行方式、外部依赖和主要业务流程。它的目标不是替代代码，而是帮助 agent 和工程师在持续迭代时快速建立上下文，减少重复阅读主链路代码的成本。

当前文档覆盖：

- `control_main.md`：Flink 任务入口、运行参数、配置加载和主流程。
- `processing_scenarios.md`：standard、aggregate、datamining 输入在 control 内部的主要处理场景。
- `kafka.md`：Kafka 输入输出、优先级 topic、consumer / producer 管理方式。
- `hbase.md`：control 使用的 HBase 关系表、读取函数和写入函数。
- `fusion.md`：control 如何调用 fusion 逻辑，以及 fusion 返回后如何更新关系和分发结果。
- `trace.md`：trace 初始化、事件写入、错误码和 POI platform 通知逻辑。

维护建议：

- 修改主入口、配置字段或外部组件调用方式时，同步更新对应文档。
- 文档中只记录配置字段名和使用方式，不记录真实地址、账号、密码、topic 等敏感值。
- 如果代码中的命名与业务概念存在历史拼写差异，例如 `fussion`，文档应保留可检索的代码拼写，同时说明实际含义。

## English

The `agent_doc` directory records the structure, runtime model, external dependencies, and major business flows of the control module. It is not a replacement for source code. Its purpose is to give agents and engineers a stable context base for future iterations.

Current documents:

- `control_main.md`: Flink entry point, runtime arguments, configuration loading, and the top-level pipeline.
- `processing_scenarios.md`: Main handling scenarios for standard, aggregate, and datamining inputs.
- `kafka.md`: Kafka inputs and outputs, priority topics, and consumer / producer management.
- `hbase.md`: HBase relationship tables, read functions, and write function used by control.
- `fusion.md`: How control invokes fusion logic and handles relation updates and downstream dispatch after fusion.
- `trace.md`: Trace initialization, event writing, error codes, and POI platform notification behavior.

Maintenance notes:

- Update these docs when the entry point, config fields, or external component usage changes.
- Keep sensitive runtime values out of documentation. Record field names and behavior only.
- When source code has historical spellings such as `fussion`, keep the searchable spelling in docs and explain the intended meaning.
