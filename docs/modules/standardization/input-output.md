# Standardization Input Output

## Input Shape

标准化入口消费的是 JSON 字符串，`InputProcessFunction` 会把它反序列化为 `InputMessage`。

`InputMessage` 关键字段包括：

- `ods_id`
- `source`
- `messageType`
- `debugInfo`
- `priority`
- `region`
- `ods_content`
- `is_need_distribute`

以及一个特殊缓存字段：

- `stvwCachedPp`
  仅 `stvw` 使用。`GetODSContentID` 可直接把算法侧 `pp_schema` 缓存到这里，避免 pp JSON 来回转换。

## Input Semantics

### source

`source` 决定：

- 是否走特殊分支，如 `stvw / PoiPlatform / Risk / Stat`
- `Core.processPP` 内最终走哪类 PP 处理逻辑
- 某些公共算子是否跳过，例如 `RgcProcess` 对 `stvw` 直接跳过

### messageType

`messageType` 决定：

- 是否走 `HotFix`
- 是否走 `Operation`
- 下游 `control` 如何理解这条标准化消息

常见值包括：

- `new_poi`
- `update`
- `update_aggregate`
- `update_no_aggregate`
- `refresh_delete`
- `hot_fix_new`
- `hot_fix_update`
- `hot_fix_delete`
- `merge`
- `split`

注意：标准化输入来自 access 的 `MsgInfo`，Java 字段名是 `messageType`；标准化输出 `MQSchema` 里的字段名是 `message_type`。排查 JSON 时不要混用这两个名字。

## Internal Intermediate Shape

country 流水线中的中间对象通常是：

```text
Tuple3<InputMessage, Map<String, String>, TraceMsg>
```

含义分别是：

- 原始输入消息
- ODS 提取与解析后的 address component
- 本条数据的 trace 上下文

进入 `FillPPSchema*` 后，`Map<String, String>` 会被转成：

```text
Tuple3<InputMessage, PPSchema, TraceMsg>
```

## Output Shape

主标准化作业最终输出的是 `MQSchema`，通常实际类型是 `StdMQSchema`。

`OutputKafkaProcessFunction` 会把 `MQSchema` 序列化成 JSON 字符串写回 Kafka。

输出消息至少会体现这些语义：

- `pp_id`
- `message_type`
- `priority`
- `region`
- `source`
- `pp_json`
- `index_id`
- `is_need_distribute`

`MQSchema` 常见字段：

| Field | Notes |
| --- | --- |
| `producer` | 标识消息生产模块，标准化主链路通常是 standardization。 |
| `message_type` | 下游 control / aggregate 使用的标准化消息类型。 |
| `pp_id` | 标准化后 PP id。 |
| `send_time` | 输出发送时间。 |
| `debug_info` | trace、version、source 等调试信息。 |
| `std_info` / `standard_info` | 标准化结果核心信息，具体字段由 schema 类决定。 |
| `control_info` | 给 control 链路消费的控制信息。 |
| `aggregate_info` | 给 aggregate 链路消费的召回、聚合相关信息。 |

## Side Effects

标准化不是纯计算模块。除了 Kafka 输出，它还会在链路中做 HBase side effect：

- 写 `PP`
- 写 `ODS -> PP mapping`
- 读 index / old pp / vector / zipcode / fmt mapping / ner cache

这些副作用主要发生在：

- `PPHbase`
- `DealMessageTypeAndSave`
- `HotFix`
- 各国 `FillPPSchema*`

## Extent Output Semantics

`stat` / `std_extent` 数据会根据 `debug_info.extra_info.extent_only_need_std` 再分路：

- `yes`
  只需要标准化结果
- `no`
  标准化后还要继续参与 aggregate

这也是为什么标准化代码里同时存在：

- `kafka_output_topic_std_extent`
- `kafka_output_topic_agg_extent`

## Risk Output Semantics

`RiskStandardization` 的输出不是普通标准化产物，而是经过 `TransformPPSchema` 转换后的字符串消息，直接发往 risk output Kafka，供后续 distribute / 风控链路消费。
