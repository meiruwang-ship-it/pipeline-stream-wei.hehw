# Fusion Overview

## Purpose

`fusion` 负责把 control 层输出的 `ControlMessage` 与底层 PP 关系数据合成为最终 `IndexSchema`，并对外部系统产出可消费结果。

与 standardization 的定位不同，这里不是在解析消息，而是对“聚合/更新后的语义结果”做最终存储合并决策。

## Pipeline Position

- 上游：`Control`
  - 标准化成功后会产生日志与 `ControlMQSchema`
  - 聚合、data mining、运营平台也会产生 `ControlMQSchema`
- 融合层：`FusionRichMapFunction`
- 下游：
  - HBase 索引落盘（`HbaseWriteFunction`）
  - 分发侧回流（`OutputToDistributeTag`）
  - 聚合侧回流（`OutputToAggregateTag`）

## Main Input / Output

- 输入：`Tuple2<ControlMessage, String>`
  - `f0`: 带完整控制信息的消息
  - `f1`: priority tag（high/mid/low）
- 输出：
  - `Tuple4<Boolean, ControlMessage, String, Boolean>`
  - `f0` 是否成功
  - `f1` 原消息（可能修改 `ControlMQSchema`）
  - `f2` priority
  - `f3` 是否发生 index 变化，需要回流/后续处理

## High-level Branches

- 标签路径：`firstControlFusionSchema.label_map != null`
- 父子点关系路径：`controlAddParentchildRelationSchema != null`
- 删除路径：`secondControlFusionSchema != null` 或 `controlMultiFusionSchema != null`
- 单 PP 成簇路径
- 多 PP 融合路径

## Shared Routing and Failure Shape

- 大多数路径都会在 `TraceMsg` 中写入：
  - `module = MODULE_FUSION`
  - `index_id / pp_id / trace_id / region / priority`
  - `raw_message`
- 成功输出 `Boolean=true`，失败输出 `Boolean=false`
- 与标准化相似，异常一般保留 trace 不丢数据，尽量把错误码写到事件中用于快速定位

## Control Info Consumption

`FusionRichMapFunction` 读取 `ControlMQSchema` 的关键字段顺序：

- `firstControlFusionSchema`：主融合候选
- `secondControlFusionSchema`：待删除的 index
- `controlMultiFusionSchema`：多 index 删除候选
- `controlAddParentchildRelationSchema`：父子点关系追加

每个分支不在同一层叠加，命中某分支会 return，并避免后续逻辑继续执行。

## Multi-source Special Fields

- `must_fusion_source` 白名单（`AccessUtil.DataMining/AddressStd/ZipcodeStd/Operation/ParentChild/HotFix/UpdateNoAggregate/PoiPlatform/VipMining`）参与特殊分支判定
- `data_priority.json` 提供区域下 address/location 源优先级
- `hbase_split_table_enable` 决定是否按 region 走分表

## External Dependency Summary

- HBase：PP、index、vector 表读写
- Elasticsearch：按 region 更新 ES 文档
- S3：`datasource_priority.json`（`junqi.ge/datasource_priority.json`）
- Milvus：若 index 中带 `pp_vector_list_json` 会做 upsert（`MilvusUtil`）

## Related Modules

- `docs/modules/control`（fusion 在 control 的分支中被调度）
- `docs/modules/standardization`（上游标准化结果来源）
- `docs/modules/aggregate`（聚合结果也会回到 fusion）
- `docs/modules/distribute`（fusion 输出发往分发）
