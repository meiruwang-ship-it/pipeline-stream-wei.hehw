# Fusion Flink Pipeline

## Purpose

说明 `fusion` 的执行顺序、关键分支及 `HBase/ES` 的读写边界，便于快速复盘某条消息为何没落库、为什么被当作删除。

## Control入口与连线

`Control.java` 主要调用 `Fusion` 的位置：

- `standardtoFusionDataStream`（标准化/运营平台/热修入融合）
- `aggregatetoFusionDataStream`（聚合输出回流融合）
- `dataminingtoFusionStream`（data mining 打标回流融合）
- 合并后的三路再 `union` 进入 `FusionRichMapFunction`
- `flatMap(new FusionRichMapFunction(isTestEnv))`
- 再 `process(new HbaseWriteFunction())` 落 HBase 关系变更
- 分发回流：`OutputToDistributeTag` 输出 high/low 两路
- 聚合回流：`OutputToAggregateTag` 输出 high/mid/low 三路

## Topology in current code

```text
standard / aggregate / datamining tuples (f0=ControlMessage, f1=priority)
   ->  pre-fusion enrich(trace)
   ->  FusionRichMapFunction
   ->  Tuple4<Boolean, ControlMessage, String, Boolean>
      ->  HbaseWriteFunction
      ->  OutputToDistributeTag (for distribute)
      ->  OutputToAggregateTag (for aggregate re-drive in split/split_no_reverse)
```

## FlatMap Branch Priority

`FusionRichMapFunction.flatMap(...)` 先后检查：

- `controlAddParentchildRelationSchema != null`
- `firstControlFusionSchema != null && label_map != null`
- `deletedFusionCandidate` / `multiFusionCandidate`
- `single PP`
- `normal fusion`

顺序前移意味着“关系更新”和“标签更新”都会先于普通融合执行，避免在主路径中混入副作用。

## 0. Shared Setup (open)

- `FusionConfig` 从 properties 读取配置
- `ESUtil` 初始化 ES 客户端
- `HbaseUtil` 初始化 HBase 连接
- `data_priority.json` 读取到 `address` / `location` / `datasource` 映射
- `TraceMsg.InitTrace(is_test_env)` 初始化 trace 模块

## 1. Parent-child relation branch

触发字段：`ControlMQSchema.getControlAddParentchildRelationSchema()`

- 读旧 index（`readFromIndexTable(index_id, region, trace)`）
- `node_tp == "parent"`：
  - 合并新增 parent 信息到 `child_ids`
- `node_tp == "child"`：
  - 覆盖 `parent_id`、`short_name`
- 回写 HBase + ES（`esUtil.putIntoESWithTrace`）
- 输出 `error_code = POI_PLATFORM ADD RELATION`
- 返回 `Boolean.TRUE` / `Boolean.FALSE` 取决于写入结果

## 2. Label update branch

触发字段：`firstControlFusionSchema.label_map != null`

- 读取 index
- `OperationType.UPDATE`：`index.extra_info.putAll(label_map)`
- `OperationType.DELETE`：删除对应 key
- 回写 HBase，`WRITE_TO_INDEX_OR_ES_ERROR` 会进入失败路径
- 输出成功时错误码包含 `LABEL`
- 返回 `Boolean.TRUE`

## 3. Delete branch

触发字段：

- `secondControlFusionSchema != null`（单 index 删除）
- `controlMultiFusionSchema != null`（多 index 删除）

共性行为：

- 收集待删 `index_id list`
- 每个待删 index 读取失败会报 `DEL_MERGED_INDEX_ERROR`
- 读取成功后先设 `deleted=true`
- 若 index 中仅 1 个 pp 或 source 为 `operation/merge/multi_merge`，会执行 `esUtil.deleteByIndex`
- 回写 HBase
- 若是 parent-child 子点，尝试更新 parent 的 `child_ids`
- 只有删除候选时直接 `return`

## 4. Single PP branch (single pp become index)

条件：

- `is_index_id_null == true` 或 `pp_ids.size == 1`
- `message_type != "refresh_delete"`

流程：

- 读取 `single_pp`（`readFromPPTable(pp_ids[0])`）
- 若 source 属于 `DataMining / AddressStd / ZipcodeStd`：
  - 如果已有 index，走 index 删除逻辑
  - 构造 secondControlFusionSchema 让后续流程继续按删除处理
  - 错误码 `DATAMINING DELETE`
- 否则构造新的 `IndexSchema`
  - `IndexSchema` 的 `Common/Location/Admin/Address/Poi` 深度复制自 `single_pp`
  - 初始化 `pp_ids`、`master_pp_id`、`master_address_pp_id`
  - 补充 `describe`、`raw_address`、`completeness_type`、`polygon / stvw`、`latlng_from_zipcode`、`zipcode_std_updated`
  - `alias_formatted_address` 来源于 `single_pp` 的 formatted 地址
- 若旧 index 存在，执行标签继承
  - `label_inherit`
  - `parentwithchild_inherit`
- 写 ES + HBase
  - 成功错误码 `ONE_PP_BECOME_INDEX` 或 `BECOME INDEX ONE MORE TIME`
  - 若有 `pp_vector_list_json` 则 `MilvusUtil.upsert(region, index_id, vector, ...)`

## 5. Normal fusion branch (multiple PP merge)

前置：

- 读取 `oldIndex`（`index_id` 必须能读到）
- 读取 `PPs`（`readListFromPPTable(pp_ids)`）
- 缺失 PP：
  - 写 `pp_not_exist`
  - 继续流程，只是带 `NOT_FIND_SOME_PP`

特殊退化：

- 如果全部 PP 都是挖掘源（`DataMining/AddressStd/ZipcodeStd/PolygonData/PolygonFill`），会将 `oldIndex` 标记删除并回填 `secondControlFusionSchema`
- 错误码 `ALL DATA_MINING DELETE`

主融合选择逻辑：

- 位置主源：`LocationComparator` max，排除 `ZipcodeStd/PolygonData/PolygonFill`
- 地址主源：优先 `finalComparator` 选取，先排除 `DataMining/ZipcodeStd/PolygonData/PolygonFill`，无则放宽 DataMining
- 若地址源与坐标源距离 > 200m 且地址源非 data mining，则位置源替换为地址源，写入 `DISTANCE OVER 200`

特殊覆盖顺序（后覆盖先的效果）：

- `ZipcodeStd`：覆盖 admin zipcode + 重新 generateFmt
- `Waze`：遍历整个 cluster 为地址主源补 zipcode（优先 GoogleCrawler）
- `AddressStd`：写 `Admin3`
- `VipMining`：将地址主源和位置主源都切到 vip_mining pp
- `PoiPlatform`：同上，切到 poi_platform pp
- `ParentChild`：同上，切到 parent_child pp

聚合对象构造：

- `extra_info` 中写入 `master_pp_id/source`、`master_address_pp_id/source`、`pp_ids`、`completeness_type`
- 选择 polygon 与 stvw
  - `selectBestPolygonFromCluster`
  - `selectBestStreetViewFromCluster`
- 合并 alias
  - `alias_formatted_address`
  - `alias_name`
  - `raw_address` set
- 父子点关系修复
  - 处理旧 index 是 parent child 且本次结果非 parent child：更新父 index 的 `child_ids`
  - 处理子点 `short_name` 更新：同步更新 parent 的 child 列表
- `label_inherit` + `parentwithchild_inherit`
- 写 HBase + ES
  - `esUtil.putIntoES(index, region, oldIndex)`（会在 `routing` 变化时先删旧 routing）
  - 否则 `index` 标记删除时不写 ES
  - 若有向量则 `MilvusUtil.upsert`
- 成功错误码：`NORMAL FUSION`

## 6. Trace and Return contract

输出 Tuple4：

- `Boolean`：`true` 成功、`false` 失败
- `ControlMessage`：可能修改 control info（例如删除/拆分后回填）
- `priority`：沿用输入
- `Boolean`：是否需要后续处理（如回写 HBase/回流）

失败路径一般会 `writeEvents()` 并写具体 `error_code`，由调用方通过
`OutputToDistributeTag`/`OutputToAggregateTag` 或 HBase 写失败策略决定后续动作。

## Comparison With aggregate/standardization

- standardization 产出 PP 或 control 消息
- aggregate 负责主/次关系候选产生
- fusion 决定 cluster 最终落地形态（index）并同步 ES
- control 将 fusion 结果再拆分到：
  - distribute（线上发布）
  - aggregate（split / split_no_reverse 场景回灌聚合）
