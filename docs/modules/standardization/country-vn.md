# Standardization VN

## Pipeline

```text
GetODSContentVN
  -> RgcProcess
  -> NerProcessVN
  -> StandarlizeComponentsVN
  -> FillPPSchemaVN
  -> VectorGen
  -> DealMessageTypeAndSave
```

## Main Files

- `VNProcess/GetODSContentVN.java`
- `VNProcess/NerProcessVN.java`
- `VNProcess/StandarlizeComponentsVN.java`
- `VNProcess/FillPPSchemaVN.java`

## Notable Behaviors

### fmt admin mapping

VN 明显依赖 fmt-admin mapping 结果。相关配置和逻辑会影响 admin confidence 与格式化地址。

### rgc placeholder handling

`RgcProcess` 对 VN 有一个特殊兼容：

- 若 RGC 没给出 `admin_division_3_rgc`
- 会补空字符串，减少 `FillPPSchemaVN` 分支复杂度

### vector enabled

普通 VN 标准化链路会执行 `VectorGen`。

### risk path exists

VN 风控链路同样复用 `GetODSContentVN / NerProcessVN / StandarlizeComponentsVN / FillPPSchemaVN`，再转成 distribute 风格输出。

## Related Config

- `vn_fmt_admin_mapping_table`
- `vn_pp_to_filter_table`
- `enable_vector_region`
