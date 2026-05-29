# Standardization Processing Matrix

## Purpose

用一页表快速回答这些问题：

- 某个 region 走不走 `RgcProcess`
- 有没有单独的 `StandarlizeComponents*`
- 会不会接 `VectorGen`
- 有没有 risk 分支
- 有哪些特别值得注意的 source / operator 特例

## Normal Region Matrix

| Region | GetODSContent | RGC | NER | StandarlizeComponents | FillPPSchema | VectorGen | Final Saver | Notable Special Cases |
|--------|---------------|-----|-----|------------------------|--------------|-----------|-------------|-----------------------|
| `ID` | `GetODSContentID` | Yes | `NerProcessID` | `StandarlizeComponentsID` | `FillPPSchemaID` | Yes | `DealMessageTypeAndSave` | `stvw`、zipcode std、`id_llm_fmt_table`、master address reuse |
| `TH` | `GetODSContentTH` | Yes | `NerProcessTH` | No standalone step | `FillPPSchemaTH` | Yes | `DealMessageTypeAndSave` | 无单独 `StandarlizeComponentsTH`、risk path exists |
| `VN` | `GetODSContentVN` | Yes | `NerProcessVN` | `StandarlizeComponentsVN` | `FillPPSchemaVN` | Yes | `DealMessageTypeAndSave` | fmt-admin mapping、RGC ad3 placeholder、risk path exists |
| `PH` | `GetODSContentPH` | Yes | `NerProcessPH` | `StandarlizeComponentsPH` | `FillPPSchemaPH` | Yes | `DealMessageTypeAndSave` | zipcode-heavy、`google_crawler`、polygon passthrough |
| `MY` | `GetODSContentMY` | Yes | `NerProcessMY` | `StandarlizeComponentsMY` | `FillPPSchemaMY` | Yes | `DealMessageTypeAndSave` | `google_crawler`、`stat` ad3 correction、polygon passthrough |
| `BR` | `GetODSContentBR` | Yes | `NerProcessBR` | `StandarlizeComponentsBR` | `FillPPSchemaBR` | No | `DealMessageTypeAndSave` | 多张 zipcode/street mapping 表 |
| `TW` | `GetODSContentTW` | Yes | `NerProcessTW` | `StandarlizeComponentsTW` | `FillPPSchemaTW` | No | `DealMessageTypeAndSave` | zipcode 清洗、google-like raw-address zipcode parsing |
| `SG` | `GetODSContentSG` | Yes | `NerProcessSG` | `StandarlizeComponentsSG` | `FillPPSchemaSG` | No | `DealMessageTypeAndSave` | official zipcode source、official zipcode skip NER、`google_crawler` |

## Risk Region Matrix

| Risk Region | GetODSContent | RGC | NER | StandarlizeComponents | FillPPSchema | Transform | Output |
|------------|---------------|-----|-----|------------------------|--------------|-----------|--------|
| `TH_RISK` | `GetODSContentTH` | No | `NerProcessTH` | No | `FillPPSchemaTH` | `TransformPPSchema` | risk Kafka string |
| `ID_RISK` | `GetODSContentID` | No | `NerProcessID` | `StandarlizeComponentsID` | `FillPPSchemaID` | `TransformPPSchema` | risk Kafka string |
| `VN_RISK` | `GetODSContentVN` | No | `NerProcessVN` | `StandarlizeComponentsVN` | `FillPPSchemaVN` | `TransformPPSchema` | risk Kafka string |
| `ID_RISK_SELLER` | `GetODSContentID` | No | `NerProcessID` | `StandarlizeComponentsID` | `FillPPSchemaID` | `TransformPPSchema` | risk Kafka string |

说明：

- risk 入口来自 `RiskStandardization`，不是 `StandardizationFlinkMainTH`
- risk 链路最终输出不是普通 `StdMQSchema`

## Common Cross-Cutting Branches

| Branch | Where It Enters | What Changes |
|--------|------------------|--------------|
| `hot_fix_*` | `StandardizationFlinkMainTH` first split | 进入 `HotFix`，不走普通国家流水线 |
| `merge/split/*` | `StandardizationFlinkMainTH` first split | 进入 `Operation`，直接组装运营类 `MQSchema` |
| `stat` / `std_extent` | Kafka input + `OutputKafkaProcessFunction` | 会按 `extent_only_need_std` 再分 `std_extent` / `agg_extent` |
| `stvw` | `ID` country logic + `HotFix` | 跳过普通 RGC，可能直接复用算法侧 `pp_schema` |
| `PoiPlatform` | 多国 `GetODSContent/NER/FillPPSchema` + `DealMessageTypeAndSave` | 某些 delete/undelete 跳过部分算子，且可能改写 `messageType` / source |

## Operator-Specific Exceptions

### `RgcProcess` skips

这些 source 在公共 RGC 中会直接跳过：

- `interpolation`
- `no_point_interpolation`
- `generate`
- `stvw`
- 部分 `PoiPlatform delete/undelete`

### `VectorGen` currently enabled in main flow

- `ID`
- `TH`
- `VN`
- `PH`
- `MY`

### `VectorGen` currently not wired in main flow

- `BR`
- `TW`
- `SG`

## How To Use This Page

如果你只想快速定位代码：

1. 先按 region 找到本页对应行
2. 再确认该链路是否经过 `RGC / StandarlizeComponents / VectorGen`
3. 最后再去对应 `country-*.md` 看该国家特例
