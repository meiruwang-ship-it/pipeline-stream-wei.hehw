# Standardization TW

## Pipeline

```text
GetODSContentTW
  -> RgcProcess
  -> NerProcessTW
  -> StandarlizeComponentsTW
  -> FillPPSchemaTW
  -> DealMessageTypeAndSave
```

## Main Files

- `TWProcess/GetODSContentTW.java`
- `TWProcess/NerProcessTW.java`
- `TWProcess/StandarlizeComponentsTW.java`
- `TWProcess/FillPPSchemaTW.java`

## Notable Behaviors

### zipcode normalization

`GetODSContentTW` 里多处直接对 zipcode 做格式清洗，例如去掉 `-`。

### google raw-address parsing helper

TW 针对 google-like 地址会额外解析 zipcode。

### no VectorGen in main flow

当前主链路里 TW 没有接 `VectorGen`。
