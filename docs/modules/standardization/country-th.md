# Standardization TH

## Pipeline

`TH` 的普通链路是：

```text
GetODSContentTH
  -> RgcProcess
  -> NerProcessTH
  -> FillPPSchemaTH
  -> VectorGen
  -> DealMessageTypeAndSave
```

和很多国家不同，当前主链路里没有单独的 `StandarlizeComponentsTH`。

## Main Files

- `THProcess/GetODSContentTH.java`
- `THProcess/NerProcessTH.java`
- `THProcess/FillPPSchemaTH.java`

## Notable Behaviors

### no standalone standardize step

`TH` 的一部分标准化责任是直接落在 `FillPPSchemaTH` 上的，因此看 TH 逻辑时不要机械地找 `StandarlizeComponentsTH`。

### source-specific ODS parsing

`GetODSContentTH` 会按 `source` 解析 `originContent`。目前代码中有显式分支的 TH source 包括：

- `google`
- `user`
- `tomtom`
- `here`
- `data_mining`
- `spx_driver`
- `interpolation`
- `admin_filled`
- `google_crawler`
- `statistics`
- `risk`
- `grab_crawler`
- `waze`
- `foody_aggregate`
- `foody_no_aggregate`
- `user_unsaved`
- `poi_platform`
- `parentwithchild`

解析结果通常进入 `Map<String, String>`，常见键包括：

- `raw_address`
- `admin_division_1_ods`
- `admin_division_2_ods`
- `admin_division_3_ods`
- `admin_division_4_ods`
- `zipcode`
- `latitude`
- `longitude`
- `original_*`
- `pp_json`

新增 TH source 时，如果 `GetODSContentTH` 没有对应解析分支，即使 access 已经写入 ODS，也可能在标准化层得到空 map 或缺字段结果。

### NER context

`NerProcessTH` 会根据 source 选择行政区上下文：

- `user` / `spx_driver` / `risk` 使用 ODS 中的 admin1/admin2
- 其他普通 source 通常使用 RGC 结果
- `statistics` 有单独统计覆盖率逻辑
- `interpolation` / `admin_filled` 这类 PP 结构数据会跳过或弱化普通 NER 处理

### vector enabled

主链路会在 `FillPPSchemaTH` 之后执行 `VectorGen`。

### risk path exists

风控链路里也复用 `GetODSContentTH -> NerProcessTH -> FillPPSchemaTH`，但输出会经 `TransformPPSchema` 发往 risk Kafka。

### parsing-tool experiment comments

`StandardizationFlinkMainTH` 里保留了一段被注释掉的 parsing tool 实验代码，说明 TH 曾经考虑过 Python UDF 式 parsing。当前主链路并未启用它。

### confidence by source

`FillPPSchemaTH.th_confidence` 为 source 设置 PP confidence 和坐标 confidence。新增 TH source 时必须补充该 map，否则 `setCommonInfo` 中读取 confidence 可能产生异常或空值风险。

当前参考值包括：

| Source | Confidence |
| --- | --- |
| `poi_platform` | 99 |
| `google` / `google_crawler` / `grab_crawler` / `waze` | 60 |
| `foody_aggregate` | 62 |
| `foody_no_aggregate` | 61 |
| `here` | 20 |
| `user` / `admin_filled` | 18 |
| `spx_driver` | 15 |
| `interpolation` | 12 |
| `user_unsaved` | 10 |
| `statistics` / `risk` | 0 |
| `parentwithchild` | 78 |

### admin3 and zipcode normalization

`FillPPSchemaTH.updateAdmin3` 会先用 `filterUtils.isThAdmin3Standard` 判断 `(ad1, ad2, ad3)` 是否在官方层级中。如果 ad3 不标准，会尝试：

1. 使用 `th_std_address_mapping_table` 做映射修正
2. 清空 ad3 后按 lat/lon 调 RGC 回填
3. 只有当 PP 的 ad1/ad2 与 RGC 的 ad1/ad2 一致时才采用 RGC ad3

zipcode 会在 `FillPPSchemaID.updateZipcode` 中基于 TH zipcode 映射补齐或修正。

### filter source whitelist

`filterUtils.sources` 维护了一份 source 白名单，TH 新 source 如果需要经过通用过滤或校验逻辑，也要同步确认该集合是否包含对应 source。

## New TH Source Checklist

接入新的 TH source 时，至少确认：

1. `AccessUtil` 有 source 常量
2. `Core.processODS` 有 source / TH 分支
3. ODS schema 或专用 access processor 能生成稳定 raw id
4. `GetODSContentTH` 能解析该 source 的 `originContent`
5. `NerProcessTH` 的行政区上下文选择符合该 source 数据特征
6. `FillPPSchemaTH.th_confidence` 有 source confidence
7. `FillPPSchemaTH` 有对应 `process*` 或可复用现有 PP 结构处理
8. `filterUtils.sources` 等白名单不阻断该 source
9. trace 中能看到 `ods_id -> pp_id -> index_id` 的完整链路

## Related Config

- `th_latlng_to_zipcode_mapping_table`
- `th_std_address_mapping_table`
- `enable_vector_region`

## Related Docs

- [../../cases/th-ad3-process-flow.md](/Users/wei.hehw/cursor/pipeline-stream/docs/cases/th-ad3-process-flow.md)
