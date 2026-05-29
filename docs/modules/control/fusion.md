# Fusion Integration

## 中文

control 模块不是只做路由。它会在内部调用 `FusionRichMapFunction` 执行 fusion 逻辑，并根据 fusion 结果更新 HBase 关系和输出下游消息。

## 输入来源

进入 fusion 的流主要来自三类：

- standard 场景：如 `update_no_aggregate`、`hot_fix_update`、`hot_fix_delete`、`merge`、`split_specified_cluster`、`split_independent_cluster`、`refresh_delete`、`multi_merge`、POI platform 场景等。
- aggregate 场景：`ControlAggregateProcess` 输出的 aggregate-to-fusion 流。
- datamining 场景：`ControlDataminingProcess` 输出的 label 更新流。

另外，`split` 和 `split_no_reverse` 会单独形成一条需要回 aggregate 的 fusion 链路，因为 fusion 后还要触发重新聚合。

## Fusion 调用方式

`Control.java` 中会将需要 fusion 的流 union，然后调用：

- `flatMap(new FusionRichMapFunction(isTestEnv))`

返回值类型：

- `Tuple4<Boolean, ControlMessage, String, Boolean>`

其中第一个字段表示 fusion 是否成功。后续 distribute 过滤当前只检查这个字段。

## 与 Fusion 模块的边界

control 直接依赖并调用 fusion 函数，但 ES、Milvus、S3 动态配置和 index 内容写入等细节属于 fusion 模块自身职责。control 侧主要关注：

- 组装 `ControlFusionSchema`。
- 提供已有 pp-index / index-pp 关系。
- 调用 fusion。
- 根据 fusion 结果更新关系表。
- 输出 distribute 或 aggregate 消息。

从 control 代码自身看，control 不直接执行 ES 查询，也不直接调用 UDF。相关能力如果出现在 fusion 内部，应在 fusion 模块文档中维护。

## Fusion 后关系更新

fusion 成功后进入 `HbaseWriteFunction`。该函数根据 `ControlFusionSchema` 的组合形态更新关系：

- first schema：新增、更新、split no reverse 或 reverse relation。
- second schema：删除、hot fix delete、split 删除。
- first + second：两个 index merge。
- first + multi：multi_merge。

如果 fusion 后仍需要重新 aggregate，`HbaseWriteFunction` 会 emit 新消息回 aggregate 输出链路。

## 输出到 Distribute

fusion 成功且满足当前过滤条件的消息会进入 `OutputToDistributeTag`：

- high priority 输出到 distribute high。
- mid / low priority 输出到 distribute low。

输出前会补 trace 事件 `OUTPUT_TO_DISTRIBUTE`。

## 输出回 Aggregate

以下来源会输出或回流到 aggregate：

- `new_poi`
- `hot_fix_new`
- `update_aggregate`
- `refresh`
- `update_no_aggregate` fallback
- `split` / `split_no_reverse` fusion 后需要重聚合的 pp

输出前会补 trace 事件 `OUTPUT_TO_AGGREGATE`。

## English

The control module is not only a router. It invokes `FusionRichMapFunction` internally, then updates HBase relationships and emits downstream messages based on fusion results.

## Input Sources

Fusion inputs mainly come from three sources:

- Standard scenarios: `update_no_aggregate`, `hot_fix_update`, `hot_fix_delete`, `merge`, `split_specified_cluster`, `split_independent_cluster`, `refresh_delete`, `multi_merge`, POI platform scenarios, and others.
- Aggregate scenarios: aggregate-to-fusion stream from `ControlAggregateProcess`.
- Datamining scenarios: label update stream from `ControlDataminingProcess`.

`split` and `split_no_reverse` have a separate fusion path because their fusion results may need to be sent back to aggregate for re-aggregation.

## Fusion Call

`Control.java` unions streams that need fusion and calls:

- `flatMap(new FusionRichMapFunction(isTestEnv))`

Return type:

- `Tuple4<Boolean, ControlMessage, String, Boolean>`

The first field indicates whether fusion succeeds. The current distribute filter only checks this field.

## Boundary With Fusion Module

Control depends on and invokes fusion logic, but ES, Milvus, S3 dynamic config, and index content writes are owned by the fusion module. Control mainly handles:

- Building `ControlFusionSchema`.
- Providing existing pp-index / index-pp relationships.
- Invoking fusion.
- Updating relationship tables based on fusion result.
- Emitting distribute or aggregate messages.

From control code itself, control does not directly perform ES queries or call UDF. If these capabilities appear inside fusion, they should be documented in fusion module docs.

## Relation Updates After Fusion

After fusion succeeds, results go to `HbaseWriteFunction`. It updates relationships based on the shape of `ControlFusionSchema`:

- First schema: add, update, split no reverse, or reverse relation.
- Second schema: delete, hot fix delete, or split delete.
- First + second: merge two indexes.
- First + multi: multi_merge.

If re-aggregation is still needed after fusion, `HbaseWriteFunction` emits a new message to the aggregate output path.

## Output To Distribute

Messages that pass the current success filter enter `OutputToDistributeTag`:

- High priority goes to distribute high.
- Mid / low priorities go to distribute low.

Trace event `OUTPUT_TO_DISTRIBUTE` is added before output.

## Output Back To Aggregate

These sources can output or flow back to aggregate:

- `new_poi`
- `hot_fix_new`
- `update_aggregate`
- `refresh`
- `update_no_aggregate` fallback
- pp ids requiring re-aggregation after `split` / `split_no_reverse` fusion

Trace event `OUTPUT_TO_AGGREGATE` is added before output.
