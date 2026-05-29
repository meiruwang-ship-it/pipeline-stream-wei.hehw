# Access Source Contracts

## Purpose
按常见 source 类型拆分 `content_str` 子契约，帮助人和 Agent 更准确地选择模板和校验字段。

## Scope
覆盖当前 `access_tools` 上游正式常见的 4 类 source：
- `user`
- `google`
- `spx_driver`
- `foody`

另外补充几类常见非例行或特殊 source：
- `google_crawler`
- `grab_crawler`
- `stvw`
- `sg_official_zipcode`
- `hot_fix`

不覆盖：
- `here`
- `tomtom`
- `risk`
- `poi_platform`
- `operation`
- 其他非 `access_tools` 主接入链路 source

说明：
- `here` / `tomtom` 在 Java 中有历史路由，但不属于当前 `access_tools` 主接入链路的重点模板。
- `data_mining` / `address_std` / `zipcode_std` 常由 `hot_fix` payload 在 `ODSHotFix.process` 中改写得到，不应默认按普通 preprocess source 接入。

## How To Use
1. 先确认 Kafka 外层消息满足 [field-contracts.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/field-contracts.md)
2. 再按 `source` 查本页对应子契约
3. 找到最接近的国家脚本模板
4. 检查 Java `Core.processODS` 是否已有匹配分支

## User

### Current Java Routing
`Core.processODS` 当前对 `source == "user"` 的主要路由：
- `TH` -> 专用处理 `ODSUser.processUserTH`
- `ID/PH/MY/VN/BR/TW/SG` -> 走 `ODSUserSchemaTH` 或 `ODSInformationSchema`

### Typical Preprocess Templates
- `th/th_user_preprocess_insert.py`
- `vn/vn_user_preprocess_insert.py`
- `br/br_user_preprocess_insert.py`
- `id/id_user_preprocess_insert.py`
- `my/my_user_preprocess_insert.py`
- `ph/ph_user_preprocess_insert.py`

### Typical content_str Shape
常见关键字段：
- `id`
- `unique_id`
- `userid`
- `address`
- `state`
- `city`
- `district`
- `town`
- `zipcode`
- `latitude`
- `longitude`

常见可选字段：
- `user_verified`
- `user_adjusted`
- `geoinfo_confirm`
- `data_type`
- `admin_division_*_filled`
- `algo_xy_*`

### Minimum Recommended Keys
- `id`
- `unique_id`
- `address`
- `state`
- `city`
- `zipcode`
- `latitude`
- `longitude`

### Notes
- `unique_id` 是当前最重要的 raw id 候选之一
- `TH/VN/MY` 这一支通常共享相近 schema
- `PH` 的 user 路由和其他国家不完全一致，接入时要特别看 Java 分支

## Google

### Current Java Routing
`Core.processODS` 当前对 `source == "google"` 的主要路由：
- `TH` -> 专用处理 `ODSGoogle.processGoogle`
- `MY/ID/VN/BR/TW/SG` -> 走 `ODSGoogleSchema`
- `PH` -> 走 `ODSInformationSchema`

### Typical Preprocess Templates
- `th/th_google_preprocess_insert.py`
- `my/my_google_preprocess_insert.py`
- `vn/vn_google_preprocess_insert.py`
- `id/id_google_preprocess_insert.py`
- `br/br_google_preprocess_insert.py`
- `ph/ph_google_preprocess_insert.py`

### Typical content_str Shape
常见关键字段：
- `place_id`
- `formatted_address`
- `geometry`
- `address_components`
- `types`
- `latitude`
- `longitude`
- `hash_key`

TH crawler / 特殊 Google 数据里还可能出现：
- `lat`
- `lon`
- `poi_name`
- `full_address`
- `address`
- `admins`
- `categories`
- `name`

### Minimum Recommended Keys
- `place_id` 或稳定唯一 id
- `formatted_address`
- 一组可用坐标：`geometry.location` 或 `latitude/longitude`
- `hash_key`

### Notes
- Google 数据形态分支较多，国家间字段不完全一致
- 如果是标准 geocoding / reverse geocoding 预处理，优先参考 `my_google_preprocess_insert.py`
- `hash_key` 是当前 Java 侧 `provideRawId()` 的重要字段

## spx_driver

### Current Java Routing
`Core.processODS` 当前对 `source == "spx_driver"` 的主要路由：
- `TH` -> 专用处理 `ODSSPX.process`
- `MY/BR/TW` -> 走 `ODSSPXSchemaMY`
- `VN` -> 走 `ODSSPXSchema`
- `ID/PH` -> 当前走 `ODSFoody.processTH` 逻辑，属于特殊分支

### Typical Preprocess Templates
- `th/th_spx_preprocess_insert.py`
- `my/my_spx_preprocess_insert.py`
- `vn/vn_spx_preprocess_insert.py`
- `id/id_spx_preprocess_insert.py`
- `br/br_spx_preprocess_insert.py`
- `ph/ph_spx_preprocess_insert.py`

### Typical content_str Shape For MY/BR/TW Branch
- `lm_driver_pin_lng`
- `lm_driver_pin_lat`
- `buyer_address_l1`
- `buyer_address_l2`
- `buyer_address_l3`
- `buyer_address_l4`
- `buyer_address_zipcode`
- `buyer_address`
- `hash_key`

### Typical content_str Shape For VN Branch
- `id`
- `driver_id`
- `latitude`
- `longitude`
- `order_id`
- `buyer_id`
- `address`
- `admin_division_1`
- `admin_division_2`
- `admin_division_3`
- `zipcode`
- `source_id`
- `source_version`
- `hash_key`
- `algo_xy_*`

### Minimum Recommended Keys
- 稳定地址字段
- 一组可用坐标字段
- `hash_key`
- 能识别订单或来源记录的 key，如 `order_id`

### Notes
- `spx_driver` 是外层 source 正式口径，不建议只写成 `spx`
- 该 source 的国家分支差异最大，Agent 不能只按 source 套模板，必须同时看 region

## Foody

### Current Java Routing
`Core.processODS` 当前对 `source == "foody"` 的主要路由：
- `VN` -> `ODSFoody.process`
- `MY` -> `ODSFoodySchemaMY`
- `ID` -> `ODSFoody.processTH`

### Typical Preprocess Templates
- `th/th_foody_preprocess_insert.py`
- `vn/vn_foody_preprocess_insert.py`
- `my/my_foody_preprocess_insert.py`
- `id/id_foody_preprocess_insert.py`

注意：
- 当前 coverage 里 `BR/PH/SG/TW` 没有 foody preprocess

### Typical content_str Shape For MY Branch
- `complete_latitude`
- `complete_longitude`
- `delivery_address`
- `delivery_state`
- `delivery_city`
- `delivery_district`
- `delivery_latitude`
- `delivery_longitude`
- `hash_key`

### Minimum Recommended Keys
- 一组地址主字段
- 一组可用坐标
- `hash_key`

### Notes
- `foody` 的国家分支也不统一，尤其 `VN/ID/MY` 的逻辑并不共享同一 schema 类
- 新接入如果是 `foody`，优先按最接近国家模板复制，不建议跨 source 借模板

## Hot Fix

### Why It Is Different
`hot_fix` 不是典型的 `access_tools` 上游离线接入 source。

它的特点是：
- 通常直接进 `access`
- `content_str` 是 `HotFixOdsSchema`
- 在 `access` 阶段会根据 payload 形态改写 source

### Current Java Routing
- `Core.processODS` 中 `source == hot_fix` -> `ODSHotFix.process`

### Outer Message Requirements
- `source = hot_fix`
- `region`
- `version`
- `content_str = HotFixOdsSchema JSON`

### Key Payload Blocks
- `hotfix_info`
- `location_info`
- `address_info`
- `pp_info`
- `polygon`
- `polygon_data`

### Special Notes
- `fix_type` 影响最终 `messageType`
- payload block 影响最终 `source`
- 它后续会显著影响 `standardization` 和 `control` 路由

详情见：
- [hot-fix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix.md)

## Google Crawler

### Current Java Routing
`Core.processODS` 当前对 `source == "google_crawler"` 的主要路由：
- 所有 region -> `ODSSource.process(inputMessage, ODSGoogleSchema.class)`

### Typical Producer Templates
`google_crawler` 多见于 non-routine producer 的历史片段中，例如：
- `access_tools/producer/src/access_producer/non_routine/ph_send_access_kafka.py`
- `access_tools/producer/src/access_producer/non_routine/sg_send_access_kafka.py`
- `access_tools/producer/src/access_producer/non_routine/vn_send_access_kafka.py`
- `access_tools/producer/src/access_producer/non_routine/br_send_access_kafka.py`

### Typical content_str Shape
因为下游复用 `ODSGoogleSchema`，字段可参考 `google`：
- `hash_key`
- `place_id` 或稳定唯一 id
- `formatted_address` / `full_address` / `address`
- `lat` / `lon` 或 `latitude` / `longitude`
- `poi_name` / `name`
- `admins`
- `categories`

### Minimum Recommended Keys
- `hash_key`
- 一组地址字段
- 一组可用坐标

### Notes
- `google_crawler` 不等同于普通 `google`，但 Java 当前复用 `ODSGoogleSchema`
- 如果要转正式 routine，应补明确 preprocess 规范，而不是只复用 non-routine 历史片段
- 如果 `hash_key` 缺失，`provideRawId()` 可能无法稳定生成 raw id

## Grab Crawler

### Current Java Routing
`Core.processODS` 当前对 `source == "grab_crawler"` 的主要路由：
- 所有 region -> `ODSSource.process(inputMessage, GrabCrawlerSchema.class)`

### Typical Producer Templates
`grab_crawler` 当前更像 non-routine / 专题重投 source，常见于：
- `access_tools/producer/src/access_producer/non_routine/ph_send_access_kafka.py`
- `access_tools/producer/src/access_producer/non_routine/sg_send_access_kafka.py`
- `access_tools/producer/src/access_producer/non_routine/vn_send_access_kafka.py`

### Typical content_str Shape
关键字段来自 `GrabCrawlerSchema`：
- `poiID`
- `address`
- `raw_address`
- `name`
- `zipcode`
- `postcode`
- `latitude`
- `longitude`
- `house_number`
- `street`
- `type`
- `polygon`

### Minimum Recommended Keys
- `poiID`
- `address` 或 `raw_address`
- `latitude`
- `longitude`

### Notes
- `poiID` 是当前 `provideRawId()` 使用的 raw id
- `polygon` 只是字段之一，不等于 `polygon_data` / `polygon_fill` hot-fix 分支
- 正式接入前要确认是否需要 routine preprocess，而不是直接沿用临时 SQL

## STVW

### Current Java Routing
`Core.processODS` 当前对 `source == "stvw"` 的主要路由：
- `ODSStvw.process(inputMessage)`

Java 注册状态：
```java
// AccessUtil.java
public static final String Stvw = "stvw";

// Core.java
// stvw：数据格式 pp，可选 index_id；不为空则绑定指定 index，为空则自然入库
else if (source.equals(AccessUtil.Stvw)) {
    MsgInfo msgInfo = ODSStvw.process(inputMessage);
    if (msgInfo != null) {
        return msgInfo;
    }
}
```

**当前限制**：代码注释说明本期仅支持 `ID` 国家。

### Schema 定义
`ODSStvwSchema` 结构（`src/main/java/com/shopee/map/schema/ODSStvwSchema.java`）：

```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSStvwSchema {
    /**
     * 唯一 id = version_id + link_id + panoid_id + 唯一索引，算法侧必填，用于生成 ods_id（md5 前缀防倾斜）
     */
    private String unique_id = "";
    
    /**
     * 需要绑定 stvw 数据的 index_id；为空则自然入库
     */
    private String index_id = "";
    
    /**
     * pp 结构，算法侧字段名为 pp_schema，结构见约定文档
     */
    @SerializedName(value = "pp_schema", alternate = "pp")
    private PPSchema pp;
}
```

### Typical Producer Template
`stvw` 当前可参考：
- `access_tools/producer/src/access_producer/non_routine/id_send_access_kafka.py`

已有接入示例（ID 区域）：
```sql
SQL = '''
select * from dev_map_poi.tmp_vincent_streetview_online_version_202603013
'''
df = spark.sql(SQL)
df = df.withColumn('content_str',F.to_json(F.struct(df.columns)))\
    .withColumn("region",F.lit("ID"))\
    .withColumn("source",F.lit("stvw"))\
    .withColumn("version",F.lit(date_string))\
    .select("content_str","region","source","version")
```

### content_str Shape
关键字段来自 `ODSStvwSchema`：
- `unique_id`（必填）
- `index_id`（可选）
- `pp_schema` 或 `pp`（嵌套结构）

其中：
- `unique_id` 必填，用于生成 `ods_id`
- `index_id` 可选，不为空时绑定指定 index
- `pp_schema` / `pp` 是算法侧提供的 PP 结构

### Message Type Behavior
`ODSStvw.process` 当前行为：
- `index_id` 不为空 -> `hot_fix_update`（绑定指定簇）
- `index_id` 为空 -> `new_poi`（自然入库）

### Minimum Recommended Keys
- `unique_id`
- `pp_schema` 或 `pp`

如果需要绑定已有对象，还需要：
- `index_id`

### Notes
- `stvw` 的 payload 已经接近 PP schema，不是普通 address/raw source
- 接入前必须确认 `pp_schema` 字段结构能被 `PPSchema` 解析
- 如果走绑定更新，必须确认 `index_id` 存在且可被下游关联
- stvw 需要嵌套 `pp_schema` 结构，平铺字段必须拼装后才能反序列化
- 当前仅支持 ID 区域，其他区域接入需确认 Java 路由是否支持

## SG Official Zipcode

### Current Java Routing
`Core.processODS` 当前对 `source == "sg_official_zipcode"` 的主要路由：
- `ODSSource.process(inputMessage, ODSSGOfficialZipcode.class)`

### content_str Shape
关键字段来自 `ODSSGOfficialZipcode`：
- `latitude`
- `longitude`
- `address`
- `street`
- `blk_no`
- `building`
- `zipcode`
- `release_version`
- `is_need_distribute`

### Minimum Recommended Keys
- `zipcode`
- `address` 或 `street`
- `latitude`
- `longitude`

### Notes
- raw id 当前由 `zipcode` 生成
- `zipcode` 缺失会导致 raw id 退化或不可用
- 该 source 是 SG 官方邮编类数据，不应和普通 `google/user` 地址源混用

## Agent Guidance

### If source is `user`
- 优先复制同国家或相近国家 `*_user_preprocess_insert.py`
- 默认认为需要 `unique_id`

### If source is `google`
- 优先复制同 source 的 Google 预处理脚本
- 默认检查 `place_id`、地址、坐标、`hash_key`

### If source is `spx_driver`
- 必须先看 region，再选模板
- 不要把外层 source 写成 `spx`

### If source is `foody`
- 优先复制同国家 foody 模板
- 若目标国家没有 foody 覆盖，需要人工确认是否进入正式链路

### If source is `google_crawler`
- 确认是否只是 non-routine 历史重投
- 默认按 `ODSGoogleSchema` 校验字段
- 检查 `hash_key`、地址、坐标是否存在

### If source is `grab_crawler`
- 默认按 `GrabCrawlerSchema` 校验字段
- 检查 `poiID`、地址、坐标是否存在

### If source is `stvw`
- 默认只认为 ID 已有明确代码注释支持
- 检查 `unique_id` 和 `pp_schema` / `pp`
- 如果带 `index_id`，确认这是绑定更新而不是自然入库

### If source is `sg_official_zipcode`
- 默认只用于 SG 官方邮编类数据
- 检查 `zipcode`、地址和坐标

## Related Code
- `src/main/java/com/shopee/map/access/Core.java`
- `src/main/java/com/shopee/map/schema/ODSUserSchemaTH.java`
- `src/main/java/com/shopee/map/schema/ODSGoogleSchema.java`
- `src/main/java/com/shopee/map/schema/ODSSPXSchemaMY.java`
- `src/main/java/com/shopee/map/schema/ODSSPXSchema.java`
- `src/main/java/com/shopee/map/schema/ODSFoodySchemaMY.java`
- `src/main/java/com/shopee/map/schema/GrabCrawlerSchema.java`
- `src/main/java/com/shopee/map/schema/ODSStvwSchema.java`
- `src/main/java/com/shopee/map/schema/ODSSGOfficialZipcode.java`
