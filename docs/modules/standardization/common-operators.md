# Standardization Common Operators

## Purpose

沉淀跨国家复用的标准化公共处理逻辑。

## InputProcessFunction

路径：

- `src/main/java/com/shopee/map/standardization/InputProcessFunction.java`

职责：

- 反序列化 Kafka 输入 JSON
- 填充 `priority`
- 初始化 `TraceMsg`
- 在异常时写 `input_exception`

它是所有标准化链路共同的第一站。

## OutputKafkaProcessFunction

路径：

- `src/main/java/com/shopee/map/standardization/OutputKafkaProcessFunction.java`

职责：

- 按 `priority` 过滤 `MQSchema`
- 把 `MQSchema` 序列化为 JSON 字符串
- 对 `std_extent` 数据进一步按 `extent_only_need_std` 分路

## RgcProcess

路径：

- `src/main/java/com/shopee/map/standardization/UnivasalOperator/RgcProcess.java`

职责：

- 依据坐标调用 `RgcUtil`
- 补 `admin_division_*_rgc`
- 写 RGC trace
- 对部分 source 直接跳过

明确特殊分支：

- `interpolation / no_point_interpolation / generate`
  直接跳过
- `stvw`
  直接跳过，因为整份 pp 来自算法侧
- `PoiPlatform delete/undelete`
  直接跳过
- `MY + stat`
  会用 RGC ad3 修正原始 ad3
- `VN`
  若没有 `admin_division_3_rgc`，会补空字符串占位

## DealMessageTypeAndSave

路径：

- `src/main/java/com/shopee/map/standardization/UnivasalOperator/DealMessageTypeAndSave.java`

这是普通标准化链路的收口算子，负责：

- 调 `Filter.filter`
- 查/写 `ODS -> PP mapping`
- 查/写 `PP`
- 对已有 ODS 映射复用 old `pp_id`
- 把 `update` 兜底改成 `update_aggregate`
- 处理 `PoiPlatform / ParentChild / Stat`
- 组装最终 `MQSchema`

代码里几个非常关键的行为：

- `stat`
  会走独立统计分支，直接产出标准化消息
- filter 未通过
  也可能先保存 PP 与 mapping，再改写为 `refresh_delete`
- `PoiPlatform`
  可能回传运营平台而不是直接进入普通 control
- `ParentChild`
  某些场景下会强制改成 `hot_fix_update`

## GenerateFmt

路径：

- `src/main/java/com/shopee/map/standardization/UnivasalOperator/GenerateFmt.java`

职责：

- 生成 `formatted_address`
- 生成 `partial_formatted_address`

它常被 `HotFix` 和某些国家 `FillPPSchema*` 复用。

## VectorGen

路径：

- `src/main/java/com/shopee/map/standardization/VectorGen.java`

职责：

- 为部分国家 PP 更新向量信息

当前在主链路中明显使用的国家：

- `ID`
- `TH`
- `VN`
- `PH`
- `MY`

## PPHbase

路径：

- `src/main/java/com/shopee/map/standardization/PPHbase.java`

虽然它不是 Flink operator，但它是整个标准化模块最核心的公共依赖，封装了：

- `PP`
- `ODS`
- `Index`
- `ODS-PP mapping`
- 各种国家专项 mapping table

很多“为什么这里能读到 old pp / zipcode / fmt mapping”的答案都在这里。
