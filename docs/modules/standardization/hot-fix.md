# Standardization Hot Fix

## Purpose

说明标准化阶段如何处理：

- 真正的 `hot_fix_new / hot_fix_update / hot_fix_delete`
- 以及代码里同样复用 `HotFix` 入口的特殊 source

## Two Hot-Fix Paths In Code

标准化代码里其实存在两条“热修相关”路径：

### 1. Legacy core path

`Core.processPP` 中，当 `source == hot_fix` 时，会走：

- `PPHotFix.processHotFix`

这条路径更接近旧式“直接从 source 维度识别 hot_fix”。

### 2. Main production path

`StandardizationFlinkMainTH` 中，先按 `messageType` 分流：

- `hot_fix_new`
- `hot_fix_update`
- `hot_fix_delete`

这些消息会进入：

- `src/main/java/com/shopee/map/standardization/HotFix.java`

当前从主作业结构上看，后者才是更完整、更新的标准化热修入口。

## HotFix FlatMap Responsibilities

`HotFix.flatMap` 负责：

- 读取 ODS
- 判断 source / messageType
- 组装或修改 `PPSchema`
- 在必要时做过滤
- 写回 `PP` 与 `ODS -> PP mapping`
- 产出最终 `MQSchema`

## Important Branches By Source

`HotFix` 不只处理 source=`hot_fix`。

代码里这些 source 也会从这里进入：

- `data_mining`
- `address_std`
- `zipcode_std`
- `vip_mining`
- `polygon_fill`
- `polygonData`
- `stvw`

所以“为什么这条不是 hot_fix 却进了 HotFix.java”往往不是 bug，而是设计如此。

## True hot_fix Message Types

### hot_fix_update

语义：

- 修改已有 PP
- 按 patch 内容更新字段

常见可更新字段包括：

- `admin_division_1..5`
- `poi_name`
- `street_*`
- `area_*`
- `house_number`
- `building_number`
- `floor_number`
- `room_number`
- `latitude`
- `longitude`

### hot_fix_new

语义：

- 生成新的 PP
- source_name 仍记为 `hot_fix`

### hot_fix_delete

语义：

- 生成删除型标准化消息
- 下游由 `control / fusion / distribute` 继续处理

## stvw Inside HotFix

`stvw` 是热修页里最容易漏掉的特殊分支。

在 `HotFix.flatMap` 中：

- `stvw` 不按 `HotFixOdsSchema` 解析
- 它走 `stvwProcess`
- ODS 实际按 `ODSStvwSchema` 解析
- 直接复用算法侧 `pp`
- 可选读取 `index_id`
- 会把 `stvw_index_id` 放入 `extra_info`

这也是为什么 `stvw` 既出现在国家文档里，也出现在热修入口里。

## Filter Behavior

过滤规则要注意：

- `hot_fix_delete` 不走普通过滤拦截
- 其他 hot-fix 分支若 `Filter.filter` 未通过
  - 仍可能先写回 `PP`
  - 仍可能写 `ODS -> PP mapping`
  - 然后打 `FILTER DATA` 并提前返回

## HBase Side Effects

`HotFix` 不是纯计算逻辑，会做这些副作用：

- `PPHbase.getOds`
- `PPHbase.getIndex`
- `PPHbase.getPP`
- `PPHbase.putPP`
- `PPHbase.putODSPPMapping`

所以热修排查时不要只盯 Kafka。

## Related Special Flows

### data_mining

- 更偏修坐标与置信度
- 可能复用或生成 data_mining source PP

### address_std / zipcode_std

- 更偏地址或 zipcode 修正

### vip_mining

- 会基于 index 与现有 pp 做更新

### polygon_fill / polygonData

- 主要处理 polygon 信息写入
- 常带固定 pp_id 生成策略

## Output

`HotFix` 最终产出 `MQSchema`，核心语义包括：

- `message_type`
- `pp_id`
- `index_id`
- `priority`
- `region`
- `source`

## Related Code

- `src/main/java/com/shopee/map/standardization/HotFix.java`
- `src/main/java/com/shopee/map/standardization/PPHotFix.java`
- `src/main/java/com/shopee/map/standardization/Core.java`
- `src/main/java/com/shopee/map/standardization/StandardizationFlinkMainTH.java`
