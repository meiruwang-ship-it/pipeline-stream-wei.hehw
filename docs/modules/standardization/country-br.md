# Standardization BR

## Pipeline

```text
GetODSContentBR
  -> RgcProcess
  -> NerProcessBR
  -> StandarlizeComponentsBR
  -> FillPPSchemaBR
  -> DealMessageTypeAndSave
```

## Main Files

- `BRProcess/GetODSContentBR.java`
- `BRProcess/NerProcessBR.java`
- `BRProcess/StandarlizeComponentsBR.java`
- `BRProcess/FillPPSchemaBR.java`

## Notable Behaviors

### explicit standardize step

BR 是标准“完整五段式”国家之一，`StandarlizeComponentsBR` 明确存在。

### zipcode / street mapping config

从配置字段可见，BR 依赖多张专项表：

- `br_zipcode_latlng_mapping_table`
- `br_zipcode_street_mapping_table`
- `br_std_address_mapping_table`
- `br_latlng_to_zipcode_mapping_table`

如果 BR 结果异常，通常不只是看代码，还要看 mapping table 质量。

### no VectorGen in main flow

当前 `StandardizationFlinkMainTH` 中，BR 链路没有接 `VectorGen`。
