# Processing Scenarios

## 中文

control 模块把不同来源的消息统一转换为控制流，再根据 message type、已有关系和 fusion 结果决定输出到 aggregate、fusion 或 distribute。

## Standard 输入场景

standard 输入经过 `PriorityFunction` 解析后，进入 `StandardOutputTag`。`StandardOutputTag` 根据 `standard_info.message_type` 拆分业务场景。

主要分流：

- `new_poi` / `hot_fix_new`：校验 pp_id 后直接构造 `ControlAggregateSchema`，发送到 aggregate。
- `update_aggregate`：读取 pp2index reverse 关系后发送到 aggregate。
- `refresh`：读取 pp2index reverse 关系后发送到 aggregate。
- `update_no_aggregate`：优先读取 pp2index 正向关系。存在关系时进入 fusion；不存在关系时 fallback 到 aggregate。
- `hot_fix_update`：读取 index2pp 和 pp2index 正向关系后进入 fusion。
- `hot_fix_delete`：读取 index2pp 后进入 fusion。
- `split`：读取 index2pp 后进入 fusion，fusion 后还会将需要重聚合的 pp 发回 aggregate。
- `merge`：读取 index 详情和 index2pp 后进入 fusion。
- `multi_merge`：读取多个 index 详情和 index2pp 后进入 fusion。
- `split_specified_cluster`：读取 index2pp 后进入 fusion。
- `split_independent_cluster`：读取 index2pp 后进入 fusion。
- `split_no_reverse`：读取 index2pp 后进入 fusion，后续可能再次发回 aggregate。
- `refresh_delete`：读取 pp2index 正向关系和 index2pp 后进入 fusion。
- `PoiPlatformNewPoi`：构造 POI platform fusion schema，直接进入 fusion。
- `PoiPlatformUpdateParentchildRelationship`：校验 parent / child 关系字段后进入 fusion。

未识别的 message type 会记录 `STANDARD_INVALID_MESSAGE_ERROR`。

## Aggregate 输入场景

aggregate 输入经过 `ControlAggregateProcess` 处理。`AggregteOutputTag` 会根据 `aggregate_info.index_id` 是否存在拆成两类。

### Aggregate Without Index

处理类：`AggregateWithoutIndexProcess`

主要逻辑：

1. 校验 `aggregate_info.pp_id`。
2. 读取 pp2index 正向关系。
3. 如果关系不存在，标记为首次 aggregate。
4. 如果关系存在，将已有 relation index 写入 control info，再读取 index2pp 进入 fusion 判断。

常见类型：

- `aggregate_without_indexid_relation_first`
- `aggregate_without_indexid_relation_before`

### Aggregate With Index

处理类：`AggregateWithIndexProcess`

主要逻辑：

1. 读取 pp2index 正向关系。
2. 如果关系不存在，标记为 `aggregate_first`。
3. 如果已有关系与 aggregate 输入 index 相同，标记为 `aggregate_with_same_index`。
4. 如果已有关系与 aggregate 输入 index 不同，标记为 `aggregate_with_diff_index`。
5. 读取 index2pp 后进入 fusion。

这部分逻辑决定 aggregate 结果应该新建 index、复用已有 index，还是触发 index 间关系调整。

## Datamining 输入场景

datamining 输入由 `ControlDataminingProcess` 处理。

`ControlDataminingProcessFunction` 会校验：

- JSON 是否能解析为 `DataMiningSchema`。
- `region` 是否在允许列表中。
- `operation_type` 是否存在。
- `label_map` 是否存在。
- `label_map` key 是否在 `dataming_labelmap_keys` 中，并且以 `data_mining` 开头。

校验通过后会：

1. 生成新的 trace id。
2. 构造 standard source 为 `label` 的 `StandardSchema`。
3. 构造包含 index id、operation type 和 label map 的 `ControlFusionSchema`。
4. 输出 low priority 控制消息进入 fusion。

datamining label 类消息在 `HbaseWriteFunction` 中不会更新 pp-index 关系。

## Fusion 后处理

进入 fusion 的 standard、aggregate、datamining 流会 union 后调用 `FusionRichMapFunction`。代码中部分变量和事件使用历史拼写 `fussion`，搜索 trace 或代码时需要保留该拼写。

fusion 成功后：

- `HbaseWriteFunction` 更新关系表。
- 需要分发的成功结果进入 distribute 输出。
- split / reverse 等需要重聚合的结果会再次发送到 aggregate。

当前 distribute 输出过滤条件只检查 fusion 返回 tuple 的 `f0`，代码注释提到 “index change”，但实际 filter 没有检查其它字段。后续调整 distribute 语义时需要注意这一点。

## English

The control module converts messages from different sources into control streams. It then decides whether to send each message to aggregate, fusion, or distribute based on message type, existing relations, and fusion results.

## Standard Input Scenarios

Standard input is parsed by `PriorityFunction` and then split by `StandardOutputTag` according to `standard_info.message_type`.

Main routes:

- `new_poi` / `hot_fix_new`: validate pp_id, build `ControlAggregateSchema`, and send to aggregate.
- `update_aggregate`: read reverse pp2index relation and send to aggregate.
- `refresh`: read reverse pp2index relation and send to aggregate.
- `update_no_aggregate`: read positive pp2index relation first. If relation exists, go to fusion; otherwise fall back to aggregate.
- `hot_fix_update`: read index2pp and positive pp2index relation, then go to fusion.
- `hot_fix_delete`: read index2pp and go to fusion.
- `split`: read index2pp and go to fusion; after fusion, pp ids that need re-aggregation are sent back to aggregate.
- `merge`: read index details and index2pp, then go to fusion.
- `multi_merge`: read multiple index details and index2pp, then go to fusion.
- `split_specified_cluster`: read index2pp and go to fusion.
- `split_independent_cluster`: read index2pp and go to fusion.
- `split_no_reverse`: read index2pp and go to fusion; follow-up aggregate output may be generated.
- `refresh_delete`: read positive pp2index relation and index2pp, then go to fusion.
- `PoiPlatformNewPoi`: build POI platform fusion schema and go directly to fusion.
- `PoiPlatformUpdateParentchildRelationship`: validate parent / child relation fields and go to fusion.

Unknown message types are logged with `STANDARD_INVALID_MESSAGE_ERROR`.

## Aggregate Input Scenarios

Aggregate input is handled by `ControlAggregateProcess`. `AggregteOutputTag` splits messages by whether `aggregate_info.index_id` is present.

### Aggregate Without Index

Handler: `AggregateWithoutIndexProcess`

Main logic:

1. Validate `aggregate_info.pp_id`.
2. Read positive pp2index relation.
3. If no relation exists, mark it as first aggregate.
4. If relation exists, write the existing relation index into control info and read index2pp for fusion decision.

Common types:

- `aggregate_without_indexid_relation_first`
- `aggregate_without_indexid_relation_before`

### Aggregate With Index

Handler: `AggregateWithIndexProcess`

Main logic:

1. Read positive pp2index relation.
2. If no relation exists, mark as `aggregate_first`.
3. If the existing relation matches the input aggregate index, mark as `aggregate_with_same_index`.
4. If the existing relation differs from the input aggregate index, mark as `aggregate_with_diff_index`.
5. Read index2pp and go to fusion.

This logic decides whether the aggregate result should create an index, reuse an existing index, or trigger index relation adjustment.

## Datamining Input Scenarios

Datamining input is handled by `ControlDataminingProcess`.

`ControlDataminingProcessFunction` validates:

- Whether JSON can be parsed as `DataMiningSchema`.
- Whether `region` is in the allowlist.
- Whether `operation_type` exists.
- Whether `label_map` exists.
- Whether each `label_map` key is configured in `dataming_labelmap_keys` and starts with `data_mining`.

After validation, it:

1. Generates a new trace id.
2. Builds a `StandardSchema` with source `label`.
3. Builds a `ControlFusionSchema` with index id, operation type, and label map.
4. Emits a low-priority control message to fusion.

Datamining label messages do not update pp-index relations in `HbaseWriteFunction`.

## After Fusion

Standard, aggregate, and datamining streams that need fusion are unioned and passed to `FusionRichMapFunction`. Some variables and events use the historical spelling `fussion`; keep this spelling when searching traces or code.

After fusion succeeds:

- `HbaseWriteFunction` updates relationship tables.
- Successful results that need distribution are emitted to distribute.
- Split / reverse results that need re-aggregation are sent back to aggregate.

The current distribute filter only checks `f0` in the fusion return tuple. The code comment mentions "index change", but the actual filter does not check additional fields. Be careful if changing distribute semantics later.
