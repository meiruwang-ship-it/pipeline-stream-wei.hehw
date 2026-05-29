# Standardization ID

## Pipeline

`ID` 是标准化里功能最重的国家之一，主链路为：

```text
GetODSContentID
  -> RgcProcess
  -> NerProcessID
  -> StandarlizeComponentsID
  -> FillPPSchemaID
  -> VectorGen
  -> DealMessageTypeAndSave
```

## Main Files

- `IDProcess/GetODSContentID.java`
- `IDProcess/NerProcessID.java`
- `IDProcess/StandarlizeComponentsID.java`
- `IDProcess/FillPPSchemaID.java`

## Notable Behaviors

### stvw support

`ID` 直接承载了 `stvw` 处理：

- `GetODSContentID` 解析算法侧 `ODSStvwSchema`
- 把 `pp` 缓存到 `inputMessage.stvwCachedPp`
- `FillPPSchemaID` 优先复用缓存 pp
- `RgcProcess` 对 `stvw` 跳过

### zipcode standardization

`FillPPSchemaID` 有一整套 zipcode 标准化逻辑：

- 读取官方 zipcode 列表
- 判断当前 pp zipcode 是否在官方列表中
- 必要时通过 HBase lat/lng 映射补 zipcode
- 把更新痕迹写进 `extra_info.zipcode_std_updated`

### ID LLM fmt override

`FillPPSchemaID` 会按 `raw_address` 查 `id_llm_fmt_table`：

- 命中时可替换 `formatted_address`
- 也可替换 `partial_formatted_address`
- 会在 `extra_info` 中留下替换标记

### polygon passthrough

`GetODSContentID` 和 `FillPPSchemaID` 都会保留 polygon 信息。

### old index / master address reuse

部分路径会从 index 的 `master_address_pp_id` 复制母 PP，再做 source-specific 调整。

## Related Config

- `id_llm_fmt_table`
- `id_latlng_to_zipcode_mapping_table`
- `enable_vector_region`

## Reading Tip

如果你只想看 `ID` 为什么和别国差这么多，先读：

1. `GetODSContentID`
2. `FillPPSchemaID`
3. `HotFix.stvwProcess`
