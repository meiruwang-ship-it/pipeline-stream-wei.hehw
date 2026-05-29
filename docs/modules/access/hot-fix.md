# Access Hot Fix

## Purpose
说明 `hot_fix` 在 `access` 阶段的接入方式、payload 结构和与普通 source 的差异。

## Scope
覆盖：
- `hot_fix` 外层消息如何进入 `access`
- `ODSHotFix.process` 如何解析 payload
- `hot_fix` 在 `access` 阶段如何改写 source 和 message type

不覆盖：
- `standardization` 内部热修填充细节
- `control` 下游控制流细节

## Why It Is Special
`hot_fix` 不属于常规的：
- preprocess -> HDFS 中间层 -> producer -> access

它更像“带业务意图的操作型接入”，通常直接进入 `access`，由 Java 专用逻辑解析。

## Entry Point
`Core.processODS` 中：
- 当 `source == hot_fix` 时，进入 `ODSHotFix.process(inputMessage)`

相关代码：
- `src/main/java/com/shopee/map/access/Core.java`
- `src/main/java/com/shopee/map/access/ODSHotFix.java`
- `src/main/java/com/shopee/map/schema/HotFixOdsSchema.java`

## Outer Message Contract
进入 `access` 的外层 Kafka 消息仍然遵循最小 `InputMessage` 外层结构：

- `source`
- `region`
- `version`
- `content_str`

其中：
- `source` 应为 `hot_fix`
- `content_str` 是 `HotFixOdsSchema` 对应 JSON

## HotFixOdsSchema Shape
核心字段：

| Field | Notes |
| --- | --- |
| `index_id` | 目标 index 标识 |
| `fix_type` | 0/1/2，对应 new/update/delete |
| `poi_info` | 新增或更新时使用的 POI 结构 |
| `id_info` | 带 `index_id` / `pp_id` |
| `hotfix_info` | 真正的热修字段 patch map |
| `location_info` | 通过 hot fix 驱动 data_mining |
| `address_info` | 通过 hot fix 驱动 address_std / zipcode_std |
| `pp_info` | 通过 hot fix 驱动 vip_mining |
| `polygon` | 通过 hot fix 驱动 polygon_fill |
| `polygon_data` | 通过 hot fix 驱动 polygon_data |

## fix_type Mapping
`AccessUtil.hotFixType(int)` 当前映射：
- `0` -> `hot_fix_new`
- `1` -> `hot_fix_update`
- `2` -> `hot_fix_delete`

## Access-Side Source Rewrite
`ODSHotFix.process` 不只是解析 `hot_fix`，还会根据 payload 形态重写 source：

### location_info present
- source 改写为 `data_mining`
- `odsID` 形如 `<index_id>_dm`
- 这类场景仍建议显式传 `fix_type = 1`

### address_info present
- 如果有 `zipcode` -> source 改写为 `zipcode_std`
- 否则 -> source 改写为 `address_std`
- `odsID` 形如 `<index_id>_zipcode_std` 或 `<index_id>_std`
- 这类场景仍建议显式传 `fix_type = 1`

### pp_info present
- source 改写为 `vip_mining`
- `odsID` 形如 `<index_id>_vip`

### polygon present
- source 改写为 `polygon_fill`
- 依赖 `id_info.pp_id`

### polygon_data present
- source 改写为 `polygon_data`
- 依赖 `id_info.pp_id`

### hotfix_info present
- source 保持 `hot_fix`
- 通常用于真正的热修更新
- `odsID` 形如 `<index_id>_hotfix`

### no special block but fix_type == new/delete
- source 保持 `hot_fix`
- `odsID` 分别形如：
  - `<index_id>_hotfix_new`
  - `<index_id>_hotfix_delete`

## ODS Output
`ODSHotFix.process` 会：
1. 生成 trace
2. 生成 `MsgInfo`
3. 将原始 `content_str` 包装成 `ODSContent`
4. 写入 ODS HBase

输出 `MsgInfo` 中最关键的是：
- `source`
- `messageType`
- `ods_id`
- `region`

## Example Payloads

### Minimal Delete
```json
{
  "source": "hot_fix",
  "region": "ID",
  "version": "20260512-1200_hotfix",
  "content_str": "{\"fix_type\":2,\"index_id\":\"PDEs6jVKB20ID\",\"id_info\":{\"index_id\":\"PDEs6jVKB20ID\",\"pp_id\":\"\"}}"
}
```

### Update With hotfix_info
```json
{
  "source": "hot_fix",
  "region": "ID",
  "version": "20260512-1201_hotfix",
  "content_str": "{\"fix_type\":1,\"index_id\":\"yOc3Ny4EM0ID\",\"id_info\":{\"index_id\":\"yOc3Ny4EM0ID\",\"pp_id\":\"\"},\"hotfix_info\":{\"poi_name\":\"new poi name\",\"admin_division_3\":\"Manggala\",\"latitude\":\"-5.1534537\",\"longitude\":\"119.4632159\"}}"
}
```

### Address Std Via Hot Fix
```json
{
  "source": "hot_fix",
  "region": "TH",
  "version": "20260512-1202_hotfix",
  "content_str": "{\"fix_type\":1,\"address_info\":{\"index_id\":\"IDX123\",\"admin_division_1\":\"Bangkok\",\"admin_division_2\":\"Pathum Wan\",\"zipcode\":\"10330\",\"confidence\":99}}"
}
```

## Risks And Notes
- `hot_fix` 不是普通静态 source，不应按 `access_tools/preprocess` 模式理解
- payload 中不同 block 决定了最终 source，会直接影响下游走哪条逻辑
- `polygon` / `polygon_data` 缺少 `id_info` 时会直接报错
- `hotfix_info` 是 patch map，不是完整 schema

## Related Docs
- [../standardization/hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/hot-fix.md)
- [../control/hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/control/hot-fix.md)
