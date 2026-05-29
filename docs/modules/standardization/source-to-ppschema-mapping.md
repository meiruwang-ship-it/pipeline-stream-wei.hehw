# Source To PPSchema Mapping

## Purpose

这页按代码总结不同国家、不同 source 的：

1. 原始字段是什么
2. 在 `GetODSContent*` 中会被归一化成什么中间 key
3. 最终映射到 `PPSchema` 哪个字段
4. 中间是否做了清洗、补齐、覆盖、复用、跳过等操作

说明：

- 这里优先覆盖各国最常见 source 和最重要特例
- 少量边缘 source 没逐字段展开时，通常复用同国家的同类模式
- 真正 source of truth 仍是各国 `GetODSContent*` 和 `FillPPSchema*`

## Reading Model

标准化里的字段映射基本分三段：

```text
raw ODS fields
  -> GetODSContent* canonical key map
  -> FillPPSchema* / country logic
  -> PPSchema
```

所以不要直接把“原始字段名”和 `PPSchema` 字段一一硬连。大多数情况都会先过一层中间 key。

## Shared Canonical Mapping

这些是跨国家最稳定的中间 key。

| Raw Field Pattern | Canonical Key | PPSchema Target | Typical Operation |
| --- | --- | --- | --- |
| `address`, `full_address`, `receiver_address`, `raw_address` | `raw_address` | `address_info.raw_address` | 可能去电话、去 GPlus、拼 name、清洗空格 |
| 原始地址备份 | `original_raw_address` | 常写入 `extra_info.raw_address` | 保留原始值，便于 trace 和回溯 |
| `lat/lon`, `latitude/longitude`, `geometry.location.*` | `latitude`, `longitude` | `location_info.center.lat/lon` | 可能被覆盖、补齐、或由 zipcode 映射修正 |
| `name`, `poi_name`, `official_poi_name` | `poi_name` 或 source-specific 名称 key | `poi_info.name_info.name[lang]` | 部分 source 不信任原始 name，会交给 NER |
| `categories[0]`, source category | `category` | `poi_info.category.value` | 常见于 crawler source |
| `zipcode`, `postal_code` | `zipcode` 或 `zipcode_parsed` | `admin_info.zipcode[0]` | 可能清洗、标准化、校验官方表、或故意不填 |
| `state/city/district/town`, `admin1..4`, `geocoded_*` | `admin_division_*_ods`, `admin_division_4_filled` | `admin_info.admin_division.*` | 可能走 RGC、mapping table、filled admin 覆盖 |
| `route`, `street_name`, `jalan_parsed`, `street_number`, `house_number_parsed` | street / house number family | `address_info.address_component.street_info` / `house_number` | 可能做切词、罗马数字化、拼 street value |
| `polygon` | `polygon` | 常写入 `extra_info.polygon` | 作为附加几何信息透传 |
| 上游已有 PP | `pp_json`, `stvwCachedPp`, `old_master_db_json` | 直接复用或复制已有 `PPSchema` | 跳过部分普通解析 |

## ID

核心代码：

- `src/main/java/com/shopee/map/standardization/IDProcess/GetODSContentID.java`
- `src/main/java/com/shopee/map/standardization/IDProcess/FillPPSchemaID.java`

### `user`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address` | `address_info.raw_address` | 先过 `removePhoneAddress`，保留清洗后地址 |
| `address` | `original_raw_address` | `extra_info.raw_address` | 保留原始地址 |
| `state` | `admin_division_1_ods` | `admin_info.admin_division_1.value` | 作为 ODS admin1 |
| `city` | `admin_division_2_ods` | `admin_info.admin_division_2.value` | 作为 ODS admin2 |
| `district` | `admin_division_3_ods` | `admin_info.admin_division_3.value` | 作为 ODS admin3 |
| `admin_division_4_filled` / `town` | `admin_division_4_filled`, `original_admin_division_4_ods` | `admin_info.admin_division_4.value` | ad4 优先走 filled 版本，后续还会标准化 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 后续可能被 ID zipcode std 改写 |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填坐标 |
| `user_verified`, `user_adjusted`, `geoinfo_confirm` | 同名 key | `common_info.confidence` 等辅助判断 | 用于置信度和行为分支辅助 |

### `google`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `formatted_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | `formatted_address` 被取出后做 `removeGPlus` |
| `geometry.location.lat/lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `address_components[*].types` | `administrative_area_level_*`, `route`, `street_number`, `postal_code` | `address_component` + admin + zipcode | 先摊平成 map，后续由 `FillPPSchemaID` 组结构 |
| `place_id` | `place_id` | `extra_info` / trace 辅助 | 主要用于过程信息，不是固定 PPSchema 主字段 |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 对 `full_address` 做 `removeGPlus` |
| `address` | 无固定最终落点 | 辅助地址解析 | 主要给后续解析参考 |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `poi_name` | `poi_name` | `poi_info.name_info.name` | 可进入 POI 名称 |
| source marker | `google_crawler_data` | 常进 `extra_info` 或流程控制 | 标记 crawler 语义 |

### `here` / `tomtom`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `admin_division_1_filled..4_filled` | `admin_division_*_ods`, `admin_division_4_filled` | `admin_info.admin_division.*` | 使用离线回填 admin，而非原始 admin |
| `admin1..4` | `original_admin_division_*_ods` | `extra_info` / trace | 保留原始 admin 备份 |
| `street_name` | `jalan_parsed` | `address_component.street_info` | 作为 jalan 解析输入 |
| `house_number` | `house_number_parsed` | `address_component.house_number` | 作为解析后 house number |
| `rt`, `rw`, `block` | `rt_parsed`, `rw_parsed`, `block_parsed` | `address_component.others` / area info | `NaN` 会被清空 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 后续仍可能被 ID zipcode std 改写 |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |

### `grab_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address` | `address_info.raw_address` | 如果地址不含 name，可能改成 `name, address` |
| `name` | `poi_name` | `poi_info.name_info.name` | 也用于判断是否需要 `need_ner_poi` |
| `house_number` | `house_number_ods` | `address_component.house_number` | 去掉 `No.` 并 trim |
| `zipcode` / 地址文本末尾数字 | `zipcode` | `admin_info.zipcode` | 可能从地址文本提取末尾 5 位 |
| `polygon` | `polygon` | `extra_info.polygon` | 透传 polygon |
| `type` | `need_ner_poi` | 流程控制 | `residential` 时可能强制走 NER POI |

### `stvw`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `pp_schema` / `pp` | `stvwCachedPp`, `pp_json` 风格复用 | 整体 `PPSchema` | 直接复用上游 PP，普通 RGC 跳过 |
| `index_id` 等算法附加信息 | `stvw_index_id` 等 | `extra_info` | 透传并保留算法侧标记 |

### ID special operations

- `FillPPSchemaID` 会做 zipcode 标准化，必要时查官方表或 HBase 更新 `admin_info.zipcode`
- 可能写 `extra_info.zipcode_std_updated`
- 可能按 `raw_address` 查 `id_llm_fmt_table`，重写 `formatted_address` 和 `partial_formatted_address`

### ID second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 组装 fmt / pfmt |
| `zipcode` | `admin_info.zipcode` | 走 `updateZipcode`，可能按官方表或 HBase 更新 |
| zipcode 被更新 | `extra_info.zipcode_std_updated` | 记录 old/new zipcode |
| `raw_address` 命中 `id_llm_fmt_table` | `address_info.formatted_address`, `address_info.partial_formatted_address` | 用 LLM fmt 结果覆盖，并写 `extra_info.id_llm_fmt_*` |
| `polygon` | `extra_info.polygon` | 透传 polygon |
| `stvw` 复用 PP | `common_info.source_name`, `extra_info.stvw_index_id` | 保留上游 PP，补 source_name / stvw 标记 |

## TH

核心代码：

- `src/main/java/com/shopee/map/standardization/THProcess/GetODSContentTH.java`
- `src/main/java/com/shopee/map/standardization/THProcess/FillPPSchemaTH.java`

### `user`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 直接保留 |
| `state`, `city`, `district` | `admin_division_1_ods..3_ods` | `admin_info.admin_division_1..3` | 直接作为 ODS admin |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 后续可能经过 TH zipcode 标准化 |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |

### `google`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `formatted_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 作为地址主文本 |
| `geometry.location` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `address_components` | `administrative_area_level_*`, `route`, `street_number`, `postal_code` | admin + street + house number + zipcode | 先摊平，再由 `FillPPSchemaTH` 消费 |
| `place_id` | `place_id` | 辅助信息 | 主要用于 trace / 调试 |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 爬虫地址文本直接进入主地址 |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `poi_name` | `poi_name` | `poi_info.name_info.name` | POI 名可被后续逻辑使用 |
| source marker | `google_crawler_data` | `extra_info` / 流程控制 | 标记 crawler 模式 |

### `here`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `official_poi_name` | `official_poi_name` | `poi_info.name_info.name` | 更偏 geocoded POI 输入 |
| `geocoded_level_2/3/4` | `geocoded_*` | `admin_info.admin_division.*` | 作为 geocoded 行政区输入 |
| `geocoded_postal_code` | geocoded postal key | `admin_info.zipcode` | 作为候选 zipcode |
| `geocoded_street_name`, `geocoded_house_number` | street/house family key | `address_component.street_info`, `house_number` | 直接供 `FillPPSchemaTH` 组装 |

### TH special operations

- TH 没有独立 `StandarlizeComponentsTH`，很多中间 key 直接在 `FillPPSchemaTH` 消费
- `th_confidence` 按 source 给 `common_info.confidence`
- `updateAdmin3` 和 zipcode 标准化可能继续改 `admin_info`、`formatted_address`、`partial_formatted_address`

### TH second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 在 `FillPPSchemaTH` 中直接生成 |
| source name | `common_info.confidence`, `location_info.center.confidence` | 由 `th_confidence` 表按 source 赋值 |
| ad3 不标准 | `admin_info.admin_division_3`, `formatted_address`, `partial_formatted_address` | 可能经 mapping 表或 RGC 回填修正 |
| `zipcode` | `admin_info.zipcode` | 可能做 TH zipcode 标准化 |
| `polygon` | `extra_info.polygon` | 对带 polygon 的 source 透传 |

## VN

核心代码：

- `src/main/java/com/shopee/map/standardization/VNProcess/GetODSContentVN.java`
- `src/main/java/com/shopee/map/standardization/VNProcess/FillPPSchemaVN.java`

### `user`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 直接保留 |
| `state`, `city`, `district` | `admin_division_1_ods..3_ods` | `admin_info.admin_division_1..3` | 直接作为 ODS admin |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 可能被后续策略保留为空或纠偏 |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 可能被 algo_xy 结果覆盖 |
| `algo_xy_loc_confidence` | `loc_confidence` | `extra_info` / 轨迹辅助 | 记录坐标修正置信度 |
| `algo_xy_is_deleted`, `algo_xy_delete_reason` | `is_deleted`, `deleted_reason` | `is_deleted`, `extra_info.deleted_reason` | 可触发删除语义或过滤语义 |
| `algo_xy_modified_lat/lon` | `latitude`, `longitude`, `raw_latitude`, `raw_longitude` | `location_info.center` + `extra_info` | 若 `is_deleted != -1`，覆盖原始坐标并保留 raw 坐标 |

### `google`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `formatted_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 先做 `removeGPlus` |
| `geometry.location` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `address_components` | `administrative_area_level_*`, `route`, `street_number`, `postal_code` | admin + street + zipcode | Google 组件映射较标准 |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus 后保留 |
| `address` | `address` | 辅助文本 | 额外保留原始 address |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `poi_name` | `poi_name` | `poi_info.name_info.name` | 作为 POI 候选名 |
| `categories[0]` | `category` | `poi_info.category.value` | 取第一个类目 |
| source marker | `google_crawler_data` | `extra_info` / 流程控制 | 标记 crawler |

### `here`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| geocoded / admin / raw address | `admin_division_*_ods`, `raw_address` | `admin_info.admin_division.*`, `address_info.raw_address` | 作为 HERE 主输入 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | VN HERE 有特例，可能不直接填最终 zipcode |

### `foody` / `foodnow` / `grab_crawler` / `waze`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| 地址文本 | `raw_address` | `address_info.raw_address` | 常保留清洗后版本 |
| name | `poi_name` | `poi_info.name_info.name` | 用于 POI 名 |
| `lat/lng` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 某些 source 可能故意不最终落库 |
| 清洗后地址 | `raw_address_after_delete_bracket` | `extra_info.raw_address_after_delete_bracket` | 供后续 fmt/pfmt 或调试使用 |

### VN special operations

- `FillPPSchemaVN` 会把 `data_type`、删除原因、raw 坐标等写进 `extra_info`
- `vn_fmt_admin_mapping_table` 会继续改 `formatted_address`、`partial_formatted_address` 和 admin confidence

### VN second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 统一生成 fmt / pfmt |
| `raw_address_after_delete_bracket` | `extra_info.raw_address_after_delete_bracket` | 保留清洗后地址版本 |
| `deleted_reason`, `raw_latitude`, `raw_longitude`, `data_type` | `extra_info.*` | 保留坐标修正和删除原因 |
| `polygon` | `extra_info.polygon` | 透传 polygon |
| `vn_fmt_admin_mapping_table` 命中 | `formatted_address`, `partial_formatted_address`, admin confidence | 用 mapping 结果二次覆盖 |
| 特定 source zipcode 策略 | `admin_info.zipcode` | 某些 source 故意不填或清空最终 zipcode |

## PH

核心代码：

- `src/main/java/com/shopee/map/standardization/PHProcess/GetODSContentPH.java`
- `src/main/java/com/shopee/map/standardization/PHProcess/FillPPSchemaPH.java`

### `risk`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `receiver_address` | `raw_address`, `receiver_address` | `address_info.raw_address` | 按逗号切分地址文本 |
| 切分出的尾部 admin / zipcode | `admin_division_1_ods..4_ods`, `zipcode` | `admin_info.admin_division.*`, `admin_info.zipcode` | 仅当切分长度和 zipcode 格式满足条件才保留 |
| `order_id` | `order_id` | `extra_info` / 调试信息 | 透传订单信息 |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus 后作为主地址 |
| `address` | `address` | 辅助文本 | 保留额外 address |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `poi_name` | `poi_name` | `poi_info.name_info.name` | 作为 POI 名 |
| `categories[0]` | `category` | `poi_info.category.value` | 取第一个类目 |
| source marker | `google_crawler_data` | `extra_info` / 流程控制 | 标记 crawler |

### `spx_driver` / `foody` / `stat`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `admin1..4` | `admin_division_1_ods..4_ods` | `admin_info.admin_division.*` | 直接填行政区 |
| `raw_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 保留原始地址 |
| `lat/lng` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 后续可能通过 admin->zipcode mapping 修正 |

### PH special operations

- `NerProcessPH` 和 `FillPPSchemaPH` 都重度依赖 zipcode
- fmt / pfmt 可能随着 zipcode 修正被二次改写
- polygon 可透传进 `extra_info`

### PH second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 统一生成 fmt / pfmt |
| `zipcode` + admin mapping | `admin_info.zipcode`, `formatted_address`, `partial_formatted_address` | 可能按 admin->zipcode mapping 修正并重算 fmt/pfmt |
| `polygon` | `extra_info.polygon` | 透传 polygon |
| POI / crawler source | `poi_info.name_info.name`, `poi_info.category.value` | 保留 source 提供的 name/category，部分情况仍结合 NER |

## MY

核心代码：

- `src/main/java/com/shopee/map/standardization/MYProcess/GetODSContentMY.java`
- `src/main/java/com/shopee/map/standardization/MYProcess/FillPPSchemaMY.java`

### `grab`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address` | `address_info.raw_address` | 若地址不含 name，可能改成 `name, address` |
| `name` | `poi_name` | `poi_info.name_info.name` | 用于 POI 名 |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 直接填 |
| `house_number` | `house_number_ods` | `address_component.house_number` | trim 后保留 |
| `polygon` | `polygon` | `extra_info.polygon` | 透传 polygon |
| `type` | `need_ner_poi` | 流程控制 | `residential` 时倾向走 NER |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `poi_name` | `poi_name` | `poi_info.name_info.name` | 空值时置空串 |
| `categories[0]` | `category` | `poi_info.category.value` | 取第一个类目 |
| source marker | `google_crawler_data` | `extra_info` / 流程控制 | 标记 crawler |

### `ul`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| 上游完整 PP | `pp_json` | 整体 `PPSchema` | 先把已有 PP 反序列化出来 |
| `pp.getRawAddress()` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 复用已有 PP 地址 |
| `pp.GetAdmin1..4()` | `admin_division_*_ods`, `original_admin_division_*_ods` | `admin_info.admin_division.*` | 直接复用已有 PP admin |
| `pp.getZipcode()` | `zipcode` | `admin_info.zipcode` | 复用已有 zipcode |
| `pp.getLat/Lng()` | `latitude`, `longitude` | `location_info.center.lat/lon` | 复用已有坐标 |

### `spx_driver`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `buyer_address_l1/l2/l3` | `admin_division_1_ods..3_ods` | `admin_info.admin_division.1..3` | 直接映射 |
| `buyer_address_zipcode` | `zipcode` | `admin_info.zipcode` | 先去掉 `-` |
| `buyer_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 直接保留 |
| `lm_driver_pin_lat/lng` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |

### MY special operations

- `MY + stat` 在 `RgcProcess` 里可能用 RGC ad3 覆盖 ODS ad3
- polygon 可透传

### MY second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 统一生成 fmt / pfmt |
| `polygon` | `extra_info.polygon` | 透传 polygon |
| `house_number_ods` / parsed street keys | `address_component.house_number`, `street_info` | 作为结构化地址组件输入 |
| `stat` source ad3 与 RGC 不一致 | `admin_info.admin_division_3` | 可能被 RGC ad3 覆盖 |

## SG

核心代码：

- `src/main/java/com/shopee/map/standardization/SGProcess/GetODSContentSG.java`
- `src/main/java/com/shopee/map/standardization/SGProcess/FillPPSchemaSG.java`

### `official_zipcode`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 官方地址直接作为主地址 |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 后续会校验官方 zipcode 表 |
| `street` | `street` | `address_component.street_info` / fmt 生成 | 转小写后保留 |
| `blk_no` | `blk_no` | `address_component.others` / fmt 生成 | 转小写后保留 |
| `building` | `building` | `address_component.others` / fmt 生成 | 转小写后保留 |
| `release_version` | `release_version` | `extra_info` / trace | 透传版本 |
| `is_need_distribute` | `is_need_distribute` | MQ 输出控制字段 | 控制后续是否 distribute |

### `google`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `formatted_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus 后保留 |
| `geometry.location` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `address_components.country` | `country` | 准入判断 / trace | 用 short name 仅做 SG 地址判断 |
| `address_components.postal_code` | `postal_code` | `admin_info.zipcode` 候选 | 只提 postal_code，不全量摊开组件 |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `categories[0]` | `category` | `poi_info.category.value` | 保留类目 |
| source marker | `google_crawler_data` | `extra_info` / 流程控制 | 标记 crawler |
| 地址里提取的 6 位邮编 | `original_zipcode` | `extra_info` / 后续 zipcode 处理 | 通过正则提取，不直接信任为最终 zipcode |

### `user`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address` | `address_info.raw_address` | 直接保留 |
| `state`, `city`, `district`, `town` | `admin_division_1_ods..4_ods` | `admin_info.admin_division.*` | 直接映射 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 直接填，后续可能再校验 |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |

### SG special operations

- `NerProcessSG` 会对 official zipcode source 跳过普通 NER
- `FillPPSchemaSG` 会校验 zipcode 是否在官方表中，不合法时可能改写 fmt/pfmt

### SG second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 统一生成 fmt / pfmt |
| `original_zipcode` | `admin_info.zipcode` 候选 / `extra_info` | crawler 地址里提取出的邮编可作为候选值 |
| official zipcode source | `street_info`, `others`, `zipcode` | 直接强调 `street / blk_no / building / zipcode` |
| zipcode 不在官方表 | `formatted_address`, `partial_formatted_address` | 可能过滤错误 zipcode 并重写 fmt/pfmt |

## BR

核心代码：

- `src/main/java/com/shopee/map/standardization/BRProcess/GetODSContentBR.java`
- `src/main/java/com/shopee/map/standardization/BRProcess/FillPPSchemaBR.java`

### `google`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `formatted_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus 后保留 |
| `geometry.location` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `formatted_address` 文本中的邮编 | `zipcode_parsed` | `admin_info.zipcode` | 通过正则提取邮编 |
| `route`, `street_number`, `postal_code` 等 | 对应同名 key | street/admin/zipcode 候选 | Google 组件映射为后续输入 |

### `google_crawler`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `full_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus 后保留 |
| `lat`, `lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `poi_name`, `categories[0]` | `poi_name`, `category` | `poi_info.name_info.name`, `poi_info.category.value` | 作为 POI 信息 |
| 标准地址 mapping 命中 | source-specific mapping tag | `formatted_address` / `partial_formatted_address` | 可能被 BR mapping 表二次改写 |

### `spx_driver`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `buyer_address_l1/l2/l3` | `admin_division_1_ods..3_ods` | `admin_info.admin_division.1..3` | 直接映射 |
| `buyer_address_zipcode` | `zipcode` | `admin_info.zipcode` | 去掉 `-` 后输入，再可能被格式化回 `12345-678` |
| `buyer_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 直接保留 |
| `lm_driver_pin_lat/lng` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |

### BR special operations

- BR 很依赖 zipcode/street/std-address mapping 表
- zipcode 可能被格式化成 `12345-678`
- `formatted_address` / `partial_formatted_address` / ad3 都可能被 mapping 二次改写

### BR second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 统一生成 fmt / pfmt |
| `zipcode` / `zipcode_parsed` | `admin_info.zipcode` | 可能格式化为 `12345-678`，也可能校验或补齐 |
| std-address mapping 命中 | `formatted_address`, `partial_formatted_address` | 用 mapping 的标准地址覆盖 |
| ad3 来自 zipcode mapping / std mapping | `admin_info.admin_division_3` | 可能按 mapping 结果更新 |
| `polygon` | `extra_info.polygon` | 透传 polygon |

## TW

核心代码：

- `src/main/java/com/shopee/map/standardization/TWProcess/GetODSContentTW.java`
- `src/main/java/com/shopee/map/standardization/TWProcess/FillPPSchemaTW.java`

### `google`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `formatted_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 去 GPlus 后保留 |
| `geometry.location` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `route`, `street_number`, `postal_code`, admin components | 对应同名 key | admin + street + zipcode | 先摊平成 map 再生成 PPSchema |
| 地址文本中的邮编 | `zipcode_parsed` | `admin_info.zipcode` | 额外正则提取，补充 Google 组件 |

### `user`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 直接保留 |
| `state`, `city`, `district` | `admin_division_1_ods..3_ods` | `admin_info.admin_division.1..3` | 直接映射 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 先去掉 `-` |
| `latitude`, `longitude` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |

### `stat`

| 原始字段 | 中间 key | PPSchema 字段 | 处理操作 |
| --- | --- | --- | --- |
| `lat/lon` | `latitude`, `longitude` | `location_info.center.lat/lon` | 直接填 |
| `admin_division_1..4` | `admin_division_1_ods..4_ods` | `admin_info.admin_division.*` | 直接映射 |
| `zipcode` | `zipcode` | `admin_info.zipcode` | 去掉 `-` |
| `raw_address` | `raw_address`, `original_raw_address` | `address_info.raw_address` | 直接保留 |

### TW special operations

- `GetODSContentTW` 会先清洗 zipcode，例如去掉 `-`
- Google-like 地址会额外从文本中解析 zipcode

### TW second-stage transformations

| 输入 key / 状态 | 最终 PPSchema 字段 | 二次处理 |
| --- | --- | --- |
| `raw_address` + parsed/admin keys | `address_info.formatted_address`, `address_info.partial_formatted_address` | 统一生成 fmt / pfmt |
| `zipcode` / `zipcode_parsed` | `admin_info.zipcode` | 先清洗，再作为最终 zipcode 候选 |
| `polygon` | `extra_info.polygon` | 某些 source 透传 polygon |

## Final PPSchema Field Dictionaries

这部分不再按 source 看，而是按最终 `PPSchema` 字段看。

阅读方式：

- `Primary Inputs` 表示最常见的中间 key 来源
- `Common Source Families` 表示哪些 source 最常走这条映射
- `Override / Notes` 表示后续是否常被二次覆盖

### ID final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `original_raw_address` | `user`, `google`, `google_crawler`, `here`, `grab_crawler`, `stvw` | `stvw` 可直接复用上游 PP；`user/google` 可能先清洗 |
| `address_info.formatted_address` | `raw_address` + parsed/admin keys | 几乎全部 | 可能被 `id_llm_fmt_table` 覆盖 |
| `address_info.partial_formatted_address` | parsed street/house/admin keys | 几乎全部 | 可能被 `id_llm_fmt_table` 或 zipcode std 重算 |
| `admin_info.zipcode` | `zipcode`, `zipcode_parsed` | `user`, `here/tomtom`, `grab_crawler`, `google` | 常被 `updateZipcode` 更新 |
| `admin_info.admin_division_*` | `admin_division_*_ods`, `admin_division_4_filled`, parsed admin keys | `user`, `here/tomtom`, `risk*` | ad4 常优先用 filled 版本 |
| `location_info.center.lat/lon` | `latitude`, `longitude` | 几乎全部 | 可能保留原值，也可能由其他规则间接影响 |
| `poi_info.name_info.name` | `poi_name` | `google_crawler`, `grab_crawler`, `here`, 部分 `google` | 也可能结合 NER |
| `extra_info.polygon` | `polygon` | `grab_crawler`, `stvw`, 部分平台源 | 直接透传 |
| `extra_info.stvw_index_id` | `stvw_index_id` | `stvw` | 仅 `stvw` |

### TH final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address` | `user`, `google`, `google_crawler`, `here`, `foody`, `waze` | TH 更依赖 `FillPPSchemaTH` 直接消费这些 key |
| `address_info.formatted_address` | `raw_address` + parsed/admin keys | 几乎全部 | 可能因 `updateAdmin3` / zipcode std 重算 |
| `address_info.partial_formatted_address` | parsed street/house/admin keys | 几乎全部 | 同上 |
| `admin_info.zipcode` | `zipcode`, geocoded postal key | `user`, `google`, `here`, `foody`, `spx_driver` | 可能标准化 |
| `admin_info.admin_division_*` | `admin_division_*_ods`, `geocoded_*` | `user`, `google`, `here`, `tomtom` | ad3 可能被 mapping 或 RGC 修正 |
| `common_info.confidence` | source name | 几乎全部 | 由 `th_confidence` 按 source 决定 |
| `extra_info.polygon` | `polygon` | 带 polygon 的 source | 直接透传 |

### VN final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `original_raw_address` | `user`, `google`, `google_crawler`, `here`, `foody-family`, `waze` | 常保留一份 `raw_address_after_delete_bracket` 到 `extra_info` |
| `address_info.formatted_address` | `raw_address` + parsed/admin keys | 几乎全部 | 常被 `vn_fmt_admin_mapping_table` 二次改写 |
| `address_info.partial_formatted_address` | parsed street/house/admin keys | 几乎全部 | 常被 mapping 二次改写 |
| `admin_info.zipcode` | `zipcode` | `user`, `google`, `here`, `foody-family` | 某些 source 会故意不填或清空 |
| `admin_info.admin_division_*` | `admin_division_*_ods`, parsed admin keys | 多数 source | 可能因 mapping 或新二级 polygon 逻辑更新 |
| `location_info.center.lat/lon` | `latitude`, `longitude`, algo_xy modified lat/lon | `user`, `google`, `crawler`, `food-family` | `user` 可能被 algo_xy 覆盖 |
| `extra_info.deleted_reason` | `deleted_reason` | `user` 等带 algo_xy source | 记录删除或过滤原因 |
| `extra_info.raw_latitude/raw_longitude` | `raw_latitude`, `raw_longitude` | `user` | 仅坐标被覆盖时出现 |
| `extra_info.polygon` | `polygon` | 支持 polygon 的 source | 直接透传 |

### PH final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `receiver_address` | `risk`, `google_crawler`, `spx_driver`, `foody`, `stat`, `waze` | `risk` 常由文本切分而来 |
| `address_info.formatted_address` | `raw_address` + admin/zipcode keys | 几乎全部 | 受 zipcode 修正强影响 |
| `address_info.partial_formatted_address` | parsed/admin/zipcode keys | 几乎全部 | 受 zipcode 修正强影响 |
| `admin_info.zipcode` | `zipcode` | 几乎全部 | 常按 admin->zipcode mapping 修正 |
| `admin_info.admin_division_*` | `admin_division_*_ods` | `risk`, `spx_driver`, `foody`, `stat`, `user` | `risk` 来源于 receiver 文本切分 |
| `poi_info.name_info.name` | `poi_name` | `google_crawler`, `grab_crawler`, `waze` | 可结合 NER |
| `poi_info.category.value` | `category` | `google_crawler` | 常取 `categories[0]` |
| `extra_info.polygon` | `polygon` | polygon 相关 source | 直接透传 |

### MY final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `original_raw_address` | `grab`, `google_crawler`, `ul`, `spx_driver`, `foody` | `grab` 可能改成 `name, address` |
| `address_info.formatted_address` | `raw_address` + parsed/admin keys | 多数 source | 统一在 `FillPPSchemaMY` 生成 |
| `address_info.partial_formatted_address` | parsed street/house/admin keys | 多数 source | 统一生成 |
| `admin_info.zipcode` | `zipcode` | `grab`, `spx_driver`, `user-like` | `spx_driver` 先去 `-` |
| `admin_info.admin_division_*` | `admin_division_*_ods` | `spx_driver`, `foody`, `ul`, `user-like` | `stat` ad3 可能被 RGC 覆盖 |
| `address_component.house_number` | `house_number_ods`, parsed keys | `grab`, 结构化 source | 作为 house number 候选 |
| `poi_info.name_info.name` | `poi_name` | `grab`, `google_crawler`, `waze` | 常由 crawler/POI source 提供 |
| `extra_info.polygon` | `polygon` | `grab`、部分 source | 直接透传 |

### SG final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `original_raw_address` | `official_zipcode`, `google`, `google_crawler`, `user` | official source 最稳定 |
| `address_info.formatted_address` | `raw_address` + `street/blk_no/building` + admin keys | 多数 source | 可能因 zipcode 过滤被重算 |
| `address_info.partial_formatted_address` | 同上 | 多数 source | 可能因 zipcode 过滤被重算 |
| `admin_info.zipcode` | `zipcode`, `original_zipcode`, `postal_code` | `official_zipcode`, `user`, `google`, `google_crawler` | 可能以官方表校验结果为准 |
| `address_component.street_info` | `street`, `route` | `official_zipcode`, `google` | official source 更强依赖 `street` |
| `address_component.others` | `blk_no`, `building` | `official_zipcode` | 主要 SG 特例 |
| `poi_info.category.value` | `category` | `google_crawler` | 常取类目 |
| `extra_info.release_version` | `release_version` | `official_zipcode` | source 特有 |

### BR final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `original_raw_address` | `google`, `google_crawler`, `spx_driver`, `user-like` | 作为 std mapping 的基础输入 |
| `address_info.formatted_address` | `raw_address` + mapping + parsed/admin keys | 多数 source | 很常被 std-address mapping 覆盖 |
| `address_info.partial_formatted_address` | parsed/admin keys + mapping | 多数 source | 很常被 std-address mapping 覆盖 |
| `admin_info.zipcode` | `zipcode`, `zipcode_parsed` | `google`, `spx_driver`, `user-like` | 可能格式化成 `12345-678` |
| `admin_info.admin_division_3` | admin keys + zipcode/std mapping | 多数 source | 常被 mapping 结果更新 |
| `location_info.center.lat/lon` | `latitude`, `longitude` | 多数 source | 也可能由 zipcode/street mapping 间接补齐 |
| `extra_info.polygon` | `polygon` | polygon 相关 source | 直接透传 |

### TW final fields

| PPSchema 字段 | Primary Inputs | Common Source Families | Override / Notes |
| --- | --- | --- | --- |
| `address_info.raw_address` | `raw_address`, `original_raw_address` | `google`, `user`, `stat` | 直接保留 |
| `address_info.formatted_address` | `raw_address` + parsed/admin keys | 多数 source | 统一生成 |
| `address_info.partial_formatted_address` | parsed/admin keys | 多数 source | 统一生成 |
| `admin_info.zipcode` | `zipcode`, `zipcode_parsed` | `google`, `user`, `stat` | 先去 `-`，Google-like 还会额外从文本提取 |
| `admin_info.admin_division_*` | `admin_division_*_ods` | `user`, `stat`, `google-like` | 直接映射 |
| `extra_info.polygon` | `polygon` | 带 polygon 的 source | 直接透传 |

## Example Lineage

这部分给几条最常查的字段血缘样例。

格式固定为：

```text
raw field
  -> GetODSContent canonical key
  -> FillPPSchema transform
  -> final PPSchema field
```

### ID lineage

#### `zipcode`

```text
user.zipcode / here.zipcode / tomtom.zipcode / address-tail digits
  -> zipcode
  -> FillPPSchemaID.updateZipcode
  -> admin_info.zipcode
```

补充说明：

- 如果官方 zipcode 列表只有一个值，可能直接覆盖当前 zipcode
- 如果官方列表有多个值，可能继续查 HBase 决定最终 zipcode
- 更新时会写 `extra_info.zipcode_std_updated`

#### `formatted_address`

```text
raw address text + parsed street/admin keys
  -> raw_address + parsed/admin canonical keys
  -> FillPPSchemaID builds fmt/pfmt
  -> address_info.formatted_address / partial_formatted_address
```

补充说明：

- 命中 `id_llm_fmt_table` 后，fmt/pfmt 还会被再次覆盖

#### `stvw` PP reuse

```text
upstream pp_schema / pp
  -> stvwCachedPp
  -> reuse upstream PP and add stvw markers
  -> final PPSchema + extra_info.stvw_index_id
```

### TH lineage

#### `admin_division_3`

```text
user.district / google components / here geocoded_level_3
  -> admin_division_3_ods or geocoded admin keys
  -> FillPPSchemaTH.updateAdmin3
  -> admin_info.admin_division_3
```

补充说明：

- 如果 ad3 不标准，可能走 mapping 表修正
- 也可能在 ad1/ad2 一致时改用 RGC ad3

#### `confidence`

```text
source name
  -> source-specific route
  -> FillPPSchemaTH.th_confidence lookup
  -> common_info.confidence / center.confidence
```

### VN lineage

#### `location_info.center.lat/lon`

```text
user.latitude/longitude
  -> latitude / longitude
  -> if algo_xy_is_deleted != -1 then overwrite with algo_xy_modified_lat/lon
  -> location_info.center.lat/lon
```

补充说明：

- 原始坐标会额外保留到 `extra_info.raw_latitude/raw_longitude`

#### `formatted_address`

```text
raw address + parsed/admin keys
  -> raw_address + admin canonical keys
  -> FillPPSchemaVN builds fmt/pfmt
  -> vn_fmt_admin_mapping_table may rewrite them
  -> address_info.formatted_address / partial_formatted_address
```

### PH lineage

#### `risk zipcode`

```text
receiver_address tail segments
  -> zipcode
  -> FillPPSchemaPH + admin->zipcode logic
  -> admin_info.zipcode
```

补充说明：

- `receiver_address` 先按逗号切分
- 只有切分成功且尾段像数字 zipcode 时才进入正式链路

#### `polygon`

```text
ods polygon
  -> polygon
  -> FillPPSchemaPH passthrough
  -> extra_info.polygon
```

### MY lineage

#### `raw_address`

```text
grab.address + optional grab.name
  -> raw_address
  -> if address does not contain name then rewrite to "name, address"
  -> address_info.raw_address
```

#### `admin_division_3`

```text
stat.ad3
  -> admin_division_3_ods
  -> RgcProcess may replace it with RGC ad3
  -> admin_info.admin_division_3
```

### SG lineage

#### `official zipcode path`

```text
official_zipcode.zipcode
  -> zipcode
  -> FillPPSchemaSG official path + zipcode validation
  -> admin_info.zipcode
```

补充说明：

- `street`, `blk_no`, `building` 也会一起进入 fmt/pfmt 生成
- 如果 zipcode 不在官方表里，fmt/pfmt 可能被重写

#### `crawler extracted zipcode`

```text
google_crawler.full_address
  -> original_zipcode
  -> FillPPSchemaSG may use it as zipcode candidate
  -> admin_info.zipcode or extra_info reference
```

### BR lineage

#### `partial_formatted_address`

```text
raw address + parsed/admin keys
  -> raw_address + mapping-related canonical keys
  -> FillPPSchemaBR builds pfmt
  -> std-address mapping may replace pfmt
  -> address_info.partial_formatted_address
```

补充说明：

- ad3 也可能因为 mapping 结果一起被改

#### `zipcode`

```text
zipcode / zipcode_parsed
  -> zipcode
  -> BR zipcode normalization
  -> admin_info.zipcode
```

补充说明：

- 最终格式可能变成 `12345-678`

### TW lineage

#### `zipcode`

```text
user.zipcode / stat.zipcode / google-formatted-address text
  -> zipcode or zipcode_parsed
  -> remove "-"
  -> admin_info.zipcode
```

#### `formatted_address`

```text
raw address + route/street_number/admin keys
  -> canonical address keys
  -> FillPPSchemaTW builds fmt/pfmt
  -> address_info.formatted_address / partial_formatted_address
```

## Fast Summary

如果你只想先记最核心的规律：

1. `user` 类 source 在多数国家都是：
   `address/state/city/district[/town]/zipcode/lat/lon -> raw_address + admin_division_*_ods + zipcode + latitude/longitude`
2. `google` 类 source 在多数国家都是：
   `formatted_address + address_components + geometry -> raw_address + street/admin/zipcode 候选 + lat/lon`
3. `google_crawler` / `grab_crawler` / `waze` 更像：
   `POI 名 + 地址文本 + 坐标 [+ 类目/polygon]`
4. `here` / `tomtom` 往往提供更强结构化字段：
   `*_filled`, `street_name`, `house_number`, `rt/rw/block`, `geocoded_*`
5. `stvw`、`official_zipcode`、`risk`、`ul/pp_json` 都属于“复用已有结构”或“强特例”，不能按普通地址源理解

## Code Anchors

- `src/main/java/com/shopee/map/standardization/IDProcess/GetODSContentID.java`
- `src/main/java/com/shopee/map/standardization/THProcess/GetODSContentTH.java`
- `src/main/java/com/shopee/map/standardization/VNProcess/GetODSContentVN.java`
- `src/main/java/com/shopee/map/standardization/PHProcess/GetODSContentPH.java`
- `src/main/java/com/shopee/map/standardization/MYProcess/GetODSContentMY.java`
- `src/main/java/com/shopee/map/standardization/SGProcess/GetODSContentSG.java`
- `src/main/java/com/shopee/map/standardization/BRProcess/GetODSContentBR.java`
- `src/main/java/com/shopee/map/standardization/TWProcess/GetODSContentTW.java`
- 各国 `FillPPSchema*`
