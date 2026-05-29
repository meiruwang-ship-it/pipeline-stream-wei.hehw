# Standardization Flink Pipeline

## Main Entry

当前最完整的入口是 `src/main/java/com/shopee/map/standardization/StandardizationFlinkMainTH.java`。

它做了几件关键事情：

1. 初始化 Flink env、重启策略和并行度
2. 从 `StandardizationConfig` 读取 Kafka/HBase 配置
3. 消费四路输入：
   - high
   - mid
   - low
   - `std_extent`
4. 对 `std_extent` 单独做限速
5. 初始化 HBase 连接
6. 先按 `messageType` 分成：
   - hot-fix
   - operation
   - normal
7. normal 再按 region 分成：
   - `ID`
   - `TH`
   - `VN`
   - `PH`
   - `MY`
   - `PH_RISK`
   - `BR`
   - `TW`
   - `SG`
8. 各国处理完成后 union，按 priority 和 extent tag 再写回多个 Kafka

## Input Split

### By messageType

第一层分流来自 `inputMessage.messageType`：

- `hot_fix_new / hot_fix_update / hot_fix_delete`
  -> `HotFix`
- `merge / split / split_specified_cluster / split_independent_cluster / split_no_reverse / multi_merge`
  -> `Operation`
- 其他
  -> normal country flow

### By region

normal 分支继续按 `inputMessage.region` 切 side output。

这一步决定后续会调用哪一套国家算子。

## Country Pipeline Pattern

大部分国家都遵循这一模式：

```text
GetODSContent
  -> RgcProcess
  -> NerProcess
  -> StandarlizeComponents
  -> FillPPSchema
  -> VectorGen (optional)
  -> DealMessageTypeAndSave
```

旧架构文档中的“NER / SA / field mapping / filter”可以映射到当前国家链路，但不要按旧文档理解成固定四个类：

- NER：通常在 `NerProcess*`，但会依赖 source 和国家选择 ODS/RGC admin 上下文
- SA / 地址组件标准化：部分国家在 `StandarlizeComponents*`，TH 等国家则更多落在 `FillPPSchema*`
- field mapping：主要在 `GetODSContent*` 到 `FillPPSchema*` 的 map/PPSchema 转换中完成
- filter：主要在 `DealMessageTypeAndSave` 和各国 filter 工具里完成
- side effect：标准化过程中会读写 HBase，不是纯粹的 Kafka in / Kafka out 变换

但存在几个真实差异：

- `TH`
  目前没有单独的 `StandarlizeComponentsTH`，`NerProcessTH` 后直接进入 `FillPPSchemaTH`
- `PH_RISK`
  复用 `PH` 的 `GetODSContent / Ner / FillPPSchema`，但不走 `StandarlizeComponentsPH` 和 `VectorGen`
- `BR / TW / SG`
  当前主链路里没有 `VectorGen`
- `MY / TH / VN / PH / ID`
  在普通标准化链路里会执行 `VectorGen`

## Common Operators

### InputProcessFunction

- 反序列化 Kafka JSON 到 `InputMessage`
- 写入 `priority`
- 初始化 `TraceMsg`
- 记录 `kafka_input_msg`

### RgcProcess

作用：

- 对有坐标的普通数据补 RGC admin 信息
- 处理 `admin_division_*_rgc`
- 对某些 source 直接跳过

明确跳过的 source：

- `interpolation`
- `no_point_interpolation`
- `generate`
- `stvw`
- 部分 `PoiPlatform delete/undelete`

### DealMessageTypeAndSave

这是标准化普通链路里最容易被忽视但最关键的算子。它负责：

- 过滤
- 复用历史 `ods -> pp` 映射
- 根据 old pp 决定是否改写 `messageType`
- 处理 `PoiPlatform / ParentChild / Stat`
- 写 `PP` 与 `ODS-PP mapping` 到 HBase
- 最终把 `PPSchema` 转成 `MQSchema`

## Output Split

标准化输出并不只有 high/mid/low 三路。

### Priority outputs

- high Kafka
- mid Kafka
- low Kafka

由 `OutputKafkaProcessFunction(priority)` 按 `msgInfo.priority` 过滤。

### Extent outputs

对于 `stat` / `std_extent` 数据，还会根据 `debug_info.extra_info.extent_only_need_std` 再分两路：

- `yes`
  只需要 std，自身产物输出到 agg extent topic，供后续复用落盘
- `no`
  还需要继续发往 aggregate

## Risk Pipeline

`RiskStandardization` 是独立入口，不复用主作业的 union 输出方式。

它的特点：

- 单独消费 risk input Kafka
- region 只看风险国家标签
- 最终产物是字符串消息，发到 risk output Kafka
- 末尾用 `TransformPPSchema` 把 `PPSchema` 转成 distribute 侧可用格式
