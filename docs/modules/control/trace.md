# Trace

## 中文

control 模块在消息进入、错误分支、输出到 aggregate / distribute、关系更新完成等关键节点写 trace。trace 主要通过 `TraceMsg` 和 `ControlConst.traceLog(...)` 完成。

## Trace 初始化

standard / aggregate Kafka 输入经过 `PriorityFunction` 时会初始化 trace：

- 调用 `TraceMsg.InitTrace(isTestEnv)`。
- 创建 `TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_CONTROL)`。
- 记录原始消息、priority、trace id、pp id、version、region、source 等字段。

trace id 通常来自输入消息的 `debug_info.trace_id`。

datamining 输入没有上游 trace id 时，会在 `ControlDataminingProcessFunction` 中生成新的 UUID 作为 trace id。

## 常见事件

control 会在不同阶段写事件，包括但不限于：

- 输入解析和路由事件。
- 各类 HBase 关系读取结果。
- fusion 前事件，例如 `before fusion`。
- 关系更新完成事件，例如 `UPDATE_RELATIONSHIP_FINISHED`。
- 输出到 aggregate：`OUTPUT_TO_AGGREGATE`。
- 输出到 distribute：`OUTPUT_TO_DISTRIBUTE`。

代码中部分事件或变量使用历史拼写 `fussion`。排查 trace 时需要同时关注 `fusion` 和 `fussion` 拼写。

## 错误记录

错误分支通常通过 `ControlConst.traceLog(traceMsg, type, content, errCode)` 写入。

该方法会：

- 添加 event。
- 添加 error code。
- 标记 `has_error = true`。
- 调用 `writeEvents()` 写出 trace。
- 对 POI platform 任务发送失败通知。

常见错误类型包括：

- standard message type 无效。
- aggregate 输入缺少 pp_id。
- datamining JSON 解析失败或字段非法。
- HBase 关系读取异常。
- merge / multi_merge 输入不满足业务约束。
- fusion 或关系更新异常。

## 输出阶段 Trace

`OutputToAggregateTag`：

- 在消息写入 aggregate Kafka 前添加 `OUTPUT_TO_AGGREGATE`。
- 写出 trace events。
- 按 priority 输出到 high / mid / low side output。

`OutputToDistributeTag`：

- 在消息写入 distribute Kafka 前添加 `OUTPUT_TO_DISTRIBUTE`。
- 写出 trace events。
- high priority 进入 high side output，mid / low 进入 low side output。

`HbaseWriteFunction`：

- 关系更新完成后添加 `UPDATE_RELATIONSHIP_FINISHED`。
- 对于需要回 aggregate 的 split / reverse 场景，会先 emit 给 aggregate 输出链路，由后续输出节点写完整 trace。
- 对 POI platform 成功场景会发送成功通知。

## POI Platform 通知

当 trace id 以 POI platform 任务前缀开头时，control 会在失败或成功分支调用通知逻辑：

- 失败：`ControlConst.traceLog(...)` 内部发送失败通知。
- 成功：`HbaseWriteFunction` 中根据 source 和处理结果发送成功通知。

通知内容应保持和 trace 一致，方便从 POI platform 侧回查 control 处理结果。

## English

The control module writes trace events at important points: message ingestion, error branches, output to aggregate / distribute, and relationship update completion. Trace logic mainly uses `TraceMsg` and `ControlConst.traceLog(...)`.

## Trace Initialization

Standard / aggregate Kafka inputs initialize trace in `PriorityFunction`:

- Call `TraceMsg.InitTrace(isTestEnv)`.
- Create `TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_CONTROL)`.
- Record raw message, priority, trace id, pp id, version, region, source, and related fields.

The trace id usually comes from input `debug_info.trace_id`.

Datamining input may not have an upstream trace id, so `ControlDataminingProcessFunction` generates a new UUID.

## Common Events

Control writes events at different stages, including:

- Input parsing and routing.
- HBase relation read results.
- Before fusion, such as `before fusion`.
- Relationship update completion, such as `UPDATE_RELATIONSHIP_FINISHED`.
- Output to aggregate: `OUTPUT_TO_AGGREGATE`.
- Output to distribute: `OUTPUT_TO_DISTRIBUTE`.

Some events or variables use the historical spelling `fussion`. When debugging traces, search both `fusion` and `fussion`.

## Error Recording

Error branches usually call `ControlConst.traceLog(traceMsg, type, content, errCode)`.

This method:

- Adds an event.
- Adds an error code.
- Marks `has_error = true`.
- Calls `writeEvents()`.
- Sends failure notification for POI platform tasks.

Common error categories:

- Invalid standard message type.
- Aggregate input missing pp_id.
- Datamining JSON parse failure or invalid fields.
- HBase relation read exception.
- Merge / multi_merge input violating business constraints.
- Fusion or relationship update exception.

## Output Trace

`OutputToAggregateTag`:

- Adds `OUTPUT_TO_AGGREGATE` before writing to aggregate Kafka.
- Writes trace events.
- Routes messages by priority to high / mid / low side outputs.

`OutputToDistributeTag`:

- Adds `OUTPUT_TO_DISTRIBUTE` before writing to distribute Kafka.
- Writes trace events.
- Routes high priority to high output, and mid / low priorities to low output.

`HbaseWriteFunction`:

- Adds `UPDATE_RELATIONSHIP_FINISHED` after relationship updates.
- For split / reverse scenarios that need to go back to aggregate, it emits messages to the aggregate output path and lets later output nodes write the full trace.
- Sends success notifications for POI platform success scenarios.

## POI Platform Notification

When trace id starts with the POI platform task prefix, control sends notifications on failure or success:

- Failure: `ControlConst.traceLog(...)` sends failure notification.
- Success: `HbaseWriteFunction` sends success notification based on source and processing result.

Notification content should stay aligned with trace content so POI platform can trace control results back.
