# Standardization Troubleshooting

## 1. Kafka 输入能消费到，但没有标准化输出

优先检查：

- `InputProcessFunction` 是否反序列化失败
- `messageType` 是否被分到 hot-fix / operation / risk，而你只盯着 normal
- `region` 是否没有命中 `StandardizationFlinkMainTH` 的 side output

常见信号：

- trace 里有 `input_exception`
- trace 里只有 `kafka_input_msg`，没有后续国家算子事件

## 2. 数据在标准化里被过滤掉

优先检查：

- `DealMessageTypeAndSave`
- `HotFix` 中的 `Filter.filter`
- `pp.getDebug_info().getHealth_check()`

常见信号：

- error code `FILTER DATA`
- trace 里有 `FILTER DATA IS`

## 3. 明明是普通 source，却走到了 hot-fix 逻辑

这不一定是 bug。

代码里以下 source 也会通过 `HotFix` 处理：

- `data_mining`
- `address_std`
- `zipcode_std`
- `vip_mining`
- `polygon_fill`
- `polygonData`
- `stvw`

优先检查：

- `HotFix.flatMap`

## 4. stvw 行为和普通 source 完全不一样

这是预期行为。

`stvw` 相关特性包括：

- 可能直接复用算法侧 `pp_schema`
- `RgcProcess` 跳过
- `GetODSContentID` 会写 `stvwCachedPp`
- `HotFix` 里也有 `stvwProcess`

如果定位 `stvw` 问题，不要只看普通国家链路。

## 5. PoiPlatform 数据没有按预期发给 control

优先检查：

- `DealMessageTypeAndSave`

因为这里可能会：

- 改写 `messageType`
- 改写 source 为 `parentchild`
- 设置 `is_need_distribute`
- 不直接发给 control，而是先回传运营平台

## 6. 某国家结果异常，但别国正常

先定位是哪个阶段出问题：

1. `GetODSContent*`
2. `RgcProcess`
3. `NerProcess*`
4. `StandarlizeComponents*`
5. `FillPPSchema*`

然后再去对应国家文档查专项逻辑，例如：

- `ID` 看 `stvw / zipcode std / id_llm_fmt`
- `PH` 看 zipcode mapping
- `SG` 看 official zipcode
- `MY` 看 stat ad3 修正

## 7. std_extent 为什么分了两路 Kafka

优先检查：

- `OutputKafkaProcessFunction`
- `debug_info.extra_info.extent_only_need_std`

不是所有 `stat` 数据都会继续发 aggregate。

## 8. risk 标准化结果和普通标准化结果长得不一样

这是预期行为。

`RiskStandardization` 的末尾会走 `TransformPPSchema`，产物更接近 distribute 需要的字符串消息，不是普通 `StdMQSchema`。
