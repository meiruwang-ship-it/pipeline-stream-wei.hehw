# Control Hot Fix

## Purpose
说明 `hot_fix` 在 `control` 阶段如何被分流，尤其是 update / delete 的后续处理。

## Scope
覆盖：
- `StandardOutputTag`
- `Control.java`
- `Index2PPReadFunction`
- `PP2IndexPosReadFunction`

不覆盖：
- `access` 如何产生 `hot_fix` ODS
- `standardization` 如何生成 PP 或 MQSchema

## Message Types
`control` 主要关注这些标准化后消息类型：
- `hot_fix_new`
- `hot_fix_update`
- `hot_fix_delete`

## StandardOutputTag
`StandardOutputTag` 会按 `standard_info.message_type` 做 side output：

- `hot_fix_new` -> 归到 `new_poi`
- `hot_fix_update` -> side output `hot_fix_update`
- `hot_fix_delete` -> side output `hot_fix_delete`

这意味着：
- `hot_fix_new` 在 control 看起来更像普通新增
- `hot_fix_update/delete` 才是专门热修控制流

## hot_fix_update Flow
`Control.java` 中：

```text
hot_fix_update
  -> Index2PPReadFunction
  -> PP2IndexPosReadFunction
  -> collectToFussion(...)
  -> fusion
```

关键点：
- 先根据 `index_id` 读 index->pp 关系
- 再读正向关系，准备 fusion 所需信息
- 最终组装 `ControlMQSchema` 进入融合链路

## hot_fix_delete Flow
`Control.java` 中：

```text
hot_fix_delete
  -> Index2PPReadFunction
  -> build ControlFusionSchema
  -> fusion
```

关键点：
- 读取 `index_id` 对应的 `pp_id_list`
- 把当前 `pp_id` 放进 delete 需要的 `ControlFusionSchema`
- 供后续软删除、关系更新使用

## Index2PPReadFunction
`processElementHotFixUpdate(...)` 对：
- `hot_fix_update`
- `hot_fix_delete`

都会先根据 `standard_info.index_id` 去关系表读 HBase。

失败时会打对应错误码：
- `HOT_FIX_UPDATE_FIND_PPIDS_ERROR`
- `HOT_FIX_DELETE_FIND_PPIDS_ERROR`

## Notes
- `hot_fix_update` 和 `split` 在关系读取上有部分相似逻辑
- `hot_fix_delete` 会把母库 index 的删除信息放进 fusion 需要的结构
- 这条链路很依赖 `index_id`、`pp_id` 和关系表一致性

## Related Code
- `src/main/java/com/shopee/map/control/StandardOutputTag.java`
- `src/main/java/com/shopee/map/control/Control.java`
- `src/main/java/com/shopee/map/control/hbaseprocessfunction/Index2PPReadFunction.java`
- `src/main/java/com/shopee/map/control/hbaseprocessfunction/PP2IndexPosReadFunction.java`
