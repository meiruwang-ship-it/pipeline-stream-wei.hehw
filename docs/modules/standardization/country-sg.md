# Standardization SG

## Pipeline

```text
GetODSContentSG
  -> RgcProcess
  -> NerProcessSG
  -> StandarlizeComponentsSG
  -> FillPPSchemaSG
  -> DealMessageTypeAndSave
```

## Main Files

- `SGProcess/GetODSContentSG.java`
- `SGProcess/NerProcessSG.java`
- `SGProcess/StandarlizeComponentsSG.java`
- `SGProcess/FillPPSchemaSG.java`

## Notable Behaviors

### official zipcode source

SG 有一个很明确的特殊分支：官方 zipcode source。

`GetODSContentSG` 能解析 `ODSSGOfficialZipcode`，并直接产出：

- `raw_address`
- `latitude`
- `longitude`
- `zipcode`
- `street`
- `blk_no`
- `building`
- `release_version`

### skip NER for official zipcode

`NerProcessSG` 会对 `sg official zipcode` 直接跳过 NER。

### google_crawler support

`GetODSContentSG` 明确处理 `google_crawler`，并会保留：

- `google_crawler_data`
- `original_zipcode`

### no VectorGen in main flow

当前主链路中 SG 没有接 `VectorGen`。
