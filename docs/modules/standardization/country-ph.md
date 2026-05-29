# Standardization PH

## Pipeline

普通链路：

```text
GetODSContentPH
  -> RgcProcess
  -> NerProcessPH
  -> StandarlizeComponentsPH
  -> FillPPSchemaPH
  -> VectorGen
  -> DealMessageTypeAndSave
```

`PH_RISK` 简化链路：

```text
GetODSContentPH
  -> NerProcessPH
  -> FillPPSchemaPH
  -> DealMessageTypeAndSave
```

## Main Files

- `PHProcess/GetODSContentPH.java`
- `PHProcess/NerProcessPH.java`
- `PHProcess/StandarlizeComponentsPH.java`
- `PHProcess/FillPPSchemaPH.java`

## Notable Behaviors

### zipcode-heavy processing

PH 的 zipcode 逻辑很重：

- `NerProcessPH` 会把 zipcode 纳入 NER cache key
- `FillPPSchemaPH` 会按 admin->zipcode mapping 修正 zipcode
- fmt / pfmt 也可能随着 zipcode 修正一起变

### google_crawler and risk variants

`GetODSContentPH` 同时处理普通 source、`google_crawler` 与 risk 输入。

### polygon passthrough

`FillPPSchemaPH` 支持把 polygon 信息透传进 `extra_info`

### vector enabled

普通 PH 链路会执行 `VectorGen`。

## Reading Tip

如果 PH 结果看起来主要偏在 zipcode，优先看：

1. `GetODSContentPH`
2. `NerProcessPH`
3. `FillPPSchemaPH`
