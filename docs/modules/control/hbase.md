# HBase

## 中文

control 模块通过 `com.shopee.map.utils.HbaseUtil` 读写关系类 HBase 表。HBase 连接在各个 Flink function 的 `open()` 阶段初始化，配置来自 `ControlConfig`。

相关连接字段包括：

- `hbase_password`
- `hbase_zookeeper_quorum`
- `hbase_zookeeper_znode_parent`
- `hbase_hadoop_security_authentication`
- `hbase_split_table_enable`

表名支持按 region 拆分。代码会先根据 region 查找 region-specific table map，如果没有匹配则回退到默认表名。

## 主要表

### pp2index 正向关系

配置字段：

- `hbase_pp2index_table_name`
- `hbase_pp2index_table_name_for_region`

Schema：

- `PP2IndexPosRelSchema`
- 主要字段：`pp_id`、`index_id`

主要用途：

- 查询一个 pp 当前绑定的 index。
- 判断 aggregate 输入是否是首次聚合、相同 index 聚合或不同 index 聚合。
- 判断 `update_no_aggregate` 是否可以直接进入 fusion。
- 支持 `refresh_delete` 等依赖现有绑定关系的场景。

### pp2index reverse / negative 关系

配置字段：

- `hbase_pp2indexreverse_table_name`
- `hbase_pp2indexreverse_table_name_for_region`

Schema：

- `PP2IndexNegRelSchema`
- 主要字段：`pp_id`、`reverse_index_ids`

主要用途：

- 为 `update_aggregate`、`refresh` 和 `update_no_aggregate` fallback 场景提供历史反查 index 列表。
- 下发给 aggregate 时填充 `ControlAggregateSchema(pp_id, reverse_index_ids)`。

### index2pp 关系

配置字段：

- `hbase_index2pp_table_name`
- `hbase_index2pp_table_name_for_region`

Schema：

- `Index2PPSchema`
- 主要字段：`index_id`、`pp_id_list`

主要用途：

- 根据 index 查询当前聚合到该 index 下的 pp 列表。
- 支持 hot fix、split、merge、aggregate with index 等需要构造 fusion 输入的场景。
- fusion 成功后由 `HbaseWriteFunction` 更新关系。

### index2index 关系

配置字段：

- `hbase_index2index_table_name`
- `hbase_index2index_table_name_for_region`

Schema：

- `Index2IndexSchema`
- 主要字段：删除 index、保留 index。

主要用途：

- merge / multi_merge 后记录旧 index 到新 index 的映射。
- 支持下游或后续任务理解 index 被合并后的继承关系。

### index 表

配置字段：

- `hbase_index_table_name`
- `hbase_index_table_name_for_region`

Schema：

- `IndexSchema`

主要用途：

- `IndexReadFunction` 会读取 index 详情，用于 merge / multi_merge 前的校验和融合输入构造。
- 当前逻辑会阻止部分特殊来源 index 参与普通 merge，例如 ParentChild、VipMining、PoiPlatform 相关来源。

## 读取函数

### `PP2IndexPosReadFunction`

读取 pp2index 正向关系，主要用于：

- `update_no_aggregate`
- aggregate with / without index
- `refresh_delete`
- parent-child hotfix 检查

当关系不存在时，部分场景会降级为 aggregate 或首次 aggregate。

### `PP2IndexReverseReadFunction`

读取 pp2index reverse 关系，主要用于：

- `update_aggregate`
- `refresh`
- `update_no_aggregate_to_aggregate`

读取结果会被写入 `ControlAggregateSchema`，再发送给 aggregate。

### `Index2PPReadFunction`

读取 index2pp 关系，并根据业务类型组装 fusion 命令，覆盖：

- hot fix update / delete
- split / split no reverse
- merge / multi_merge
- aggregate first / same index / diff index
- refresh delete

### `IndexReadFunction`

读取 index 表详情，主要用于 merge / multi_merge。它会做业务来源校验，避免特殊来源 index 被普通 merge 流程错误处理。

## 写入函数

`HbaseWriteFunction` 在 `FusionRichMapFunction` 成功后更新关系表。它的输出是可选的：某些 split / reverse 场景需要继续发回 aggregate，会 emit `Tuple2<ControlMessage, priority>`。

主要写入逻辑：

- 只有 first fusion schema：更新一个 index 的 pp 关系，处理 add pp、delete pp、reverse relation、split no reverse 等情况。
- 只有 second fusion schema：处理删除或 black-hole 类场景，例如 hot fix delete、split 删除。
- 同时有 first 和 second schema：处理两个 index merge，删除旧 index 关系，更新保留 index 关系，并写 index2index。
- first schema 加 multi schema：处理 multi_merge，批量删除旧 index2pp，更新保留 index，并写多条 index2index。

特殊跳过：

- datamining label source：如果 `operationType` 非空，表示只是标签类写入，不需要更新关系。
- POI platform parent-child relation：如果 `controlAddParentchildRelationSchema` 非空，关系更新不在这里处理。

## English

The control module reads and writes relationship HBase tables through `com.shopee.map.utils.HbaseUtil`. Connections are initialized in each Flink function's `open()` method, using values from `ControlConfig`.

Related connection fields:

- `hbase_password`
- `hbase_zookeeper_quorum`
- `hbase_zookeeper_znode_parent`
- `hbase_hadoop_security_authentication`
- `hbase_split_table_enable`

Table names can be split by region. The code first checks the region-specific table map and falls back to the default table name when no match exists.

## Main Tables

### Positive pp2index Relation

Config fields:

- `hbase_pp2index_table_name`
- `hbase_pp2index_table_name_for_region`

Schema:

- `PP2IndexPosRelSchema`
- Main fields: `pp_id`, `index_id`

Purpose:

- Query the current index bound to a pp.
- Decide whether an aggregate message is first aggregate, same-index aggregate, or different-index aggregate.
- Decide whether `update_no_aggregate` can go directly to fusion.
- Support scenarios such as `refresh_delete`.

### Reverse pp2index Relation

Config fields:

- `hbase_pp2indexreverse_table_name`
- `hbase_pp2indexreverse_table_name_for_region`

Schema:

- `PP2IndexNegRelSchema`
- Main fields: `pp_id`, `reverse_index_ids`

Purpose:

- Provide historical reverse index ids for `update_aggregate`, `refresh`, and `update_no_aggregate` fallback scenarios.
- Fill `ControlAggregateSchema(pp_id, reverse_index_ids)` before sending messages to aggregate.

### index2pp Relation

Config fields:

- `hbase_index2pp_table_name`
- `hbase_index2pp_table_name_for_region`

Schema:

- `Index2PPSchema`
- Main fields: `index_id`, `pp_id_list`

Purpose:

- Query pp ids under a given index.
- Build fusion input for hot fix, split, merge, and aggregate-with-index scenarios.
- Update relationship data after fusion succeeds.

### index2index Relation

Config fields:

- `hbase_index2index_table_name`
- `hbase_index2index_table_name_for_region`

Schema:

- `Index2IndexSchema`
- Main fields: deleted index and retained index.

Purpose:

- Record old-index to new-index mapping after merge / multi_merge.
- Help downstream or later jobs understand index inheritance after merge.

### Index Table

Config fields:

- `hbase_index_table_name`
- `hbase_index_table_name_for_region`

Schema:

- `IndexSchema`

Purpose:

- `IndexReadFunction` reads index details before merge / multi_merge validation and fusion input construction.
- The current logic blocks some special-source indexes from normal merge flows, such as ParentChild, VipMining, and PoiPlatform sources.

## Read Functions

### `PP2IndexPosReadFunction`

Reads positive pp2index relation. Main scenarios:

- `update_no_aggregate`
- Aggregate with / without index
- `refresh_delete`
- Parent-child hotfix checks

If no relation exists, some scenarios fall back to aggregate or first-aggregate handling.

### `PP2IndexReverseReadFunction`

Reads reverse pp2index relation. Main scenarios:

- `update_aggregate`
- `refresh`
- `update_no_aggregate_to_aggregate`

The result is written into `ControlAggregateSchema` and then sent to aggregate.

### `Index2PPReadFunction`

Reads index2pp relation and builds fusion commands by business type. It covers:

- Hot fix update / delete
- Split / split no reverse
- Merge / multi_merge
- Aggregate first / same index / different index
- Refresh delete

### `IndexReadFunction`

Reads index details before merge / multi_merge. It also validates source type to avoid sending special-source indexes through normal merge logic.

## Write Function

`HbaseWriteFunction` updates relationship tables after `FusionRichMapFunction` succeeds. It may emit `Tuple2<ControlMessage, priority>` for split / reverse scenarios that need to go back to aggregate.

Main write paths:

- First fusion schema only: update one index relation; handle add pp, delete pp, reverse relation, split no reverse, and similar cases.
- Second fusion schema only: handle delete or black-hole scenarios, such as hot fix delete and split delete.
- First and second schemas together: merge two indexes, delete the old index relation, update the retained index relation, and write index2index.
- First schema with multi schemas: process multi_merge, delete multiple old index2pp rows, update the retained index, and write multiple index2index rows.

Special skips:

- Datamining label source: if `operationType` is not null, it is label-only and does not require relation updates.
- POI platform parent-child relation: if `controlAddParentchildRelationSchema` is not null, relation update is handled outside this function.
