# Standardization MY

## Pipeline

```text
GetODSContentMY
  -> RgcProcess
  -> NerProcessMY
  -> StandarlizeComponentsMY
  -> FillPPSchemaMY
  -> VectorGen
  -> DealMessageTypeAndSave
```

## Main Files

- `MYProcess/GetODSContentMY.java`
- `MYProcess/NerProcessMY.java`
- `MYProcess/StandarlizeComponentsMY.java`
- `MYProcess/FillPPSchemaMY.java`

## Notable Behaviors

### broad source coverage

`GetODSContentMY` 覆盖 source 比较杂，能看到：

- `grab`
- `google_crawler`
- `spx_driver`
- `user`
- `here`
- `stat`

### polygon passthrough

`grab` 等 source 的 polygon 会透传到后续链路。

### MY stat ad3 correction

`RgcProcess` 对 `MY + stat` 有特殊修正：

- 若 ODS ad3 与 RGC ad3 不一致
- 会用 RGC ad3 覆盖

### vector enabled

普通 MY 链路会执行 `VectorGen`。
