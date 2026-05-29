# Standardization Overview

## Role In Pipeline

标准化位于 `access` 之后、`control/aggregate` 之前。它的核心职责不是简单“洗字段”，而是把不同 source、不同 region、不同消息类型的数据，统一转换成下游能消费的 PP 视图。

主链路可以概括为：

```text
Kafka input
  -> InputMessage 反序列化 + trace 初始化
  -> 按 messageType 分流 hot-fix / operation / normal
  -> normal 按 region 分流
  -> GetODSContent
  -> RGC
  -> NER / parsing
  -> StandarlizeComponents
  -> FillPPSchema
  -> VectorGen（部分国家）
  -> DealMessageTypeAndSave
  -> Kafka output + HBase side effects
```

## Legacy Architecture Doc Alignment

旧架构文档里把 standardization 描述为对 ODS 做 NER、SA、字段映射、过滤，并输出标准化 PP/MQ 的模块。这个高层职责和当前代码一致。

需要按当前代码修正理解的点：

- 当前标准化入口会先按 `messageType` 分成 hot-fix、operation、normal，再按 `region` 进入国家链路。
- 旧文档中的 NER / SA / field mapping / filter 在当前代码里不是单个统一步骤，而是分散在 `RgcProcess`、`NerProcess*`、`StandarlizeComponents*`、`FillPPSchema*`、`DealMessageTypeAndSave` 等算子中。
- 当前标准化有 HBase side effects：读 ODS，写 PP，写 ODS-PP mapping，必要时读 index、old pp、vector、zipcode、fmt mapping、ner cache。
- 当前输出字段名使用 `MQSchema` / `StdMQSchema` 的 `message_type`；它不同于 access 输入到标准化时的 `messageType`。
- 当前 `RiskStandardization` 是独立入口，不等同于普通标准化主作业里的 normal 分支。

## Main Data Model

标准化阶段最重要的几个对象：

- `InputMessage`
  Kafka 反序列化后的标准化输入，承载 `ods_id / source / messageType / priority / region / ods_content / trace`
- `Map<String, String>`
  国家处理链路中的中间 address component 容器
- `PPSchema`
  标准化阶段组装出的统一 PP 结构
- `MQSchema` / `StdMQSchema`
  发往下游 Kafka 的标准化输出
- `TraceMsg`
  每条链路的埋点、错误码与中间状态记录

## Three Branches

代码里实际上有三类标准化入口：

### 1. Normal standardization

入口在 `StandardizationFlinkMainTH`：

- 消费 high / mid / low / std_extent Kafka
- hot-fix、operation、normal 先分流
- normal 再按 region 分流
- 每个国家走自己的 `GetODSContent -> ... -> FillPPSchema -> DealMessageTypeAndSave`

### 2. Hot-fix / operation branch

- `messageType` 为 `hot_fix_*` 的消息走 `HotFix`
- `messageType` 为 `merge / split / multi_merge` 等运营消息走 `Operation`

### 3. Risk standardization

入口在 `RiskStandardization`：

- 消费 risk Kafka
- 按 `TH_RISK / ID_RISK / VN_RISK / ID_RISK_SELLER` 分流
- 产物不是普通 `StdMQSchema`，而是更靠近 distribute 使用的字符串消息

## Code Layout

### Root classes

- `StandardizationFlinkMain`
- `StandardizationFlinkMainTH`
- `RiskStandardization`
- `InputProcessFunction`
- `OutputKafkaProcessFunction`
- `DealMessageTypeAndSave`
- `HotFix`
- `Operation`
- `PPHbase`
- `StandardizationConfig`

### Country packages

- `IDProcess`
- `THProcess`
- `VNProcess`
- `PHProcess`
- `MYProcess`
- `BRProcess`
- `TWProcess`
- `SGProcess`

### Shared operators

- `UnivasalOperator/RgcProcess`
- `UnivasalOperator/DealMessageTypeAndSave`
- `UnivasalOperator/GenerateFmt`
- `VectorGen`

## Notable Real-World Branches

从代码看，标准化模块还承载了一些非常具体的业务分支：

- `stvw`
  直接复用算法侧 `pp_schema`，可以跳过部分普通地址处理
- `PoiPlatform`
  可能改写 `messageType`，甚至不直接发给 control，而是回传运营平台
- `stat` / `std_extent`
  通过 `extent_only_need_std` 分成“只做 std”与“继续发 aggregate”
- `Risk`
  走独立 risk job
- `polygon_fill / polygonData / data_mining / vip_mining / address_std / zipcode_std`
  虽然 source 名看起来不像 hot_fix，但在代码里同样经 `HotFix` 处理
