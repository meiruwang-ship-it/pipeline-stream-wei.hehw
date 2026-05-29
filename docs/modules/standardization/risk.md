# Standardization Risk

## Purpose

说明风控专用标准化入口 `RiskStandardization` 的链路与普通标准化有何不同。

## Entry

风险标准化的独立入口是：

- `src/main/java/com/shopee/map/standardization/RiskStandardization.java`

它不会复用 `StandardizationFlinkMainTH` 的 normal/hot-fix/operation union 输出。

## Input

风险作业单独消费：

- `kafka_input_topic_risk`

并使用独立消费组：

- `kafka_input_topic_risk_group_id`

输入消息仍先经过：

- `InputProcessFunction(riskLabel, isTestEnv)`

## Region Split

当前 risk 入口会按这些 region 分流：

- `TH_RISK`
- `ID_RISK`
- `VN_RISK`
- `ID_RISK_SELLER`

## Risk Pipelines

### TH_RISK

```text
GetODSContentTH
  -> NerProcessTH
  -> FillPPSchemaTH
  -> TransformPPSchema
```

### ID_RISK

```text
GetODSContentID
  -> NerProcessID
  -> StandarlizeComponentsID
  -> FillPPSchemaID
  -> TransformPPSchema
```

### VN_RISK

```text
GetODSContentVN
  -> NerProcessVN
  -> StandarlizeComponentsVN
  -> FillPPSchemaVN
  -> TransformPPSchema
```

### ID_RISK_SELLER

```text
GetODSContentID
  -> NerProcessID
  -> StandarlizeComponentsID
  -> FillPPSchemaID
  -> TransformPPSchema
```

## Key Difference From Normal Standardization

风险链路和普通标准化最重要的区别：

- 目标不是产出普通 `StdMQSchema`
- 末尾会走 `RiskProcess/TransformPPSchema`
- 最终输出是字符串消息，供 risk / distribute 侧继续处理

另外，risk 链路一般也更聚焦“地址是否合法、是否能转成结构化 PP”，而不是完整的下游聚合语义。

## Special Signals In Code

- `RiskStandardization.RISKINVALIDADDRESS = "INVALID ADDRESSS"`
- `GetODSContentID` 中有若干 risk 专用地址拆解逻辑
- `GetODSContentPH` 也存在 risk 相关分支

## Output

risk 标准化最终写入：

- `kafka_output_topic_risk`

不要把它和普通 `high / mid / low / std_extent` 输出混在一起看。

## Related Code

- `src/main/java/com/shopee/map/standardization/RiskStandardization.java`
- `src/main/java/com/shopee/map/standardization/RiskProcess/TransformPPSchema.java`
- `src/main/java/com/shopee/map/standardization/GetFlinkKafkaInteractor.java`
