# HBase To Hive Structures

## Purpose
把 `pipeline-stream` 里常用 HBase 表整理成适合分析的 Hive 视角说明，后续遇到“想查某类数据/关系/缓存/映射”时，可以直接按这份文档定位表、字段和 SQL 写法。

## Related Architecture
如果你想先理解“为什么主链路后面还会接 `HBase -> Hive -> 解析 -> 分析`”，先看：
- [hbase-to-hive-analytics-flow.md](/Users/wei.hehw/cursor/pipeline-stream/docs/architecture/hbase-to-hive-analytics-flow.md)

## Scope
- 主业务表：`ODS`、`PP`、`Index`
- 关系表：`ODS -> PP`、`Index -> PPs`、`PP -> Index`、`PP -> reverse_index_ids`、`Index -> Index`
- 缓存表：`NER`、`address vector`
- 标准化映射表：`VN fmt admin`、`VN pp to filter`、`SG official zipcode`、`ID llm fmt`、`TH/BR std address`、`ID/TH/BR latlng -> zipcode`

## Related Code
- [ODSHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/access/ODSHbase.java:15)
- [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:22)
- [HbaseWriteFunction.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/control/hbaseprocessfunction/HbaseWriteFunction.java:29)
- [HbaseToHiveSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/HbaseToHiveSchema.java:12)
- [hbaseToHiveRegisterArgsProdEnv.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/hbaseToHiveRegisterArgsProdEnv.json:1)
- [pp2index_hbaseToHiveRegisterArgsProdEnv.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/pp2index_hbaseToHiveRegisterArgsProdEnv.json:1)

## Related Config
- [accessConfig.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/accessConfig.json:1)
- [standardizationConfig.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/standardizationConfig.json:1)
- [controlConfig.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/controlConfig.json:1)

## How To Use
分析需求建议按这个顺序落：

1. 先判断你要查的是哪类对象：
- 原始接入数据：查 `ODS`
- 标准化后的单条地址/POI：查 `PP`
- 融合后的簇结果：查 `Index`
- 谁绑到哪个 index：查关系表
- 为什么标准化命中了某个特殊逻辑：查 mapping/cache 表

2. 再判断你要查的是：
- 原始字符串值
- JSON 结构里的某个路径
- rowkey 的命名和 hash 规则

3. SQL 里优先分两层写：
- 第一层：从 Hive 原表选出 `rowkey + raw info`
- 第二层：用 `get_json_object` 或 `json_tuple` 解析成分析字段

## Shared Rules

### Region split
- 多数表都支持 `hbase_split_table_enable`
- 开启后，真实表名来自 `*_table_for_region`
- 没命中 region 专表时会 fallback 到默认表
- 所以分析时要区分：
  - “逻辑表名”，例如 `pp_table`
  - “真实 HBase 表名”，例如 `MAP:map_poi__pp_layer` 或 region 子表

### HBase raw shape
如果 DataHub 只是把 HBase 同步到 Hive，而没有再做 JSON 拆列，Hive 原表通常只有这几类列：

- `rowkey`
- `info`
- `dt` 或同步日期分区

最常见模式：

```sql
row_key string,
info string,
dt string
```

也有直接按 HBase 列族列名注册的：

```sql
id string,
s_info string,
dt string
```

所以写分析 SQL 时，不要假设字段名固定；建议先 `desc formatted table_name` 看原始列名，再在 CTE 里统一 alias。

### Common SQL pattern
推荐统一起一个 `raw` CTE：

```sql
with raw as (
  select
    id as pp_id,
    s_info as pp_json,
    dt
  from map_poi.dwd_map_poi__pp_layer_d
  where dt = '${dt}'
)
select
  pp_id,
  get_json_object(pp_json, '$.common_info.source_name') as source_name,
  get_json_object(pp_json, '$.admin_info.admin_division.region') as region,
  get_json_object(pp_json, '$.admin_info.admin_division.admin_division_3.value') as ad3
from raw;
```

## Core Table Matrix

| Logical table | Main config key | Default prod table | Default test table | Column | Rowkey | Parsed shape |
| --- | --- | --- | --- | --- | --- | --- |
| ODS | `ods_table` / `hbase_table_ods` | `MAP:map_poi__ods` | `TEST:map_poi__ods` | `o:info` | `ods_id` | `ODSContent` |
| PP | `pp_table` | `MAP:map_poi__pp_layer` | `TEST:map_poi__pp_layer` | `s:info` | `pp_id` | `PPSchema` |
| Index | `index_table` | `MAP:map_poi__index` | `TEST:map_poi__index` | `s:info` | `index_id` | `IndexSchema` |
| ODS->PP mapping | `ods_pp_mapping_hbase_table` | config-driven | config-driven | `o:info` | `ods_id` | scalar `pp_id` |
| Index->PPs | `index_pps_relation_table` | config-driven | config-driven | `r:info` | `index_id` | `Index2PPSchema` JSON |
| PP->Index | `hbase_pp2index_table_name` | `MAP:map_poi__pp_index_relationship` | `TEST:map_poi__pp_index_relationship` | `r:info` | `pp_id` | `PP2IndexPosRelSchema` JSON |
| PP->reverse index ids | `hbase_pp2indexreverse_table_name` | `MAP:map_poi__pp_indexs_reverse_relationship` | `TEST:map_poi__pp_indexs_reverse_relationship` | `r:info` | `pp_id` | `PP2IndexNegRelSchema` JSON |
| Index->Index | `hbase_index2index_table_name` | `MAP:map_poi__index_index_relationship` | `TEST:map_poi__index_index_relationship` | `r:info` | `old_index_id` | `Index2IndexSchema` JSON |
| NER cache | `ner_result_table` | config-driven | config-driven | `s:info` | raw key or sha256(raw_address) | `NerSchema` |
| Vector cache | `vector_table_name` | `MAP:map_poi__address_vector` | `TEST:map_poi__address_vector` | `s:info` | `sha256(fmt)[0:5] + '_' + fmt` | scalar vector string |

## HBase To Hive Mapping
这部分维护 Google Sheet `POI Pipeline Hbase相关记录` / `Hbase2Hive 同步记录` 里的 HBase 与 Hive 对应关系。

列口径：
- `sync_hive_table`: DataHub/HBase2Hive 直接同步落地表，通常保留 HBase 原始列结构。
- `etl_task`: 对直接同步表做解析、拆字段或按国家拆分的 Data Studio / Scheduler 任务名。
- `default_extract_table`: 默认解析落地表；若有区域表，以区域表为准。
- `region_extract_tables`: 按国家拆分的解析落地表，国家后缀统一小写。

### Sheet Matrix

| HBase table | sync task | sync_hive_table | etl_task | default_extract_table | region_extract_tables |
| --- | --- | --- | --- | --- | --- |
| `MAP:map_poi__pp_index_relationship` | `137955` | `map_poi.ods_pipeline_pp2index_relationship_daily` | `pp2index_table_etl` | `map_poi.dwd_pipeline_pp2index_relationship_daily` | `map_poi.dwd_pipeline_pp2index_<region>_relationship_daily` |
| `MAP:map_poi__pp_indexs_reverse_relationship` | `138729` | `map_poi.ods_pipeline_pp2reverseindexids_relationship_daily` | `pp2reverseindexids_table_etl` | `map_poi.dwd_pipeline_pp2reverseindexids_relationship_daily` | `map_poi.dwd_pipeline_pp2reverseindexids_<region>_relationship_daily` |
| `MAP:map_poi__index_pps_relationship` | `138689` | `map_poi.ods_pipeline_index2pps_relationship_daily` | `index2pps_table_etl` | `map_poi.dwd_pipeline_index2pps_relationship_daily` | `map_poi.dwd_pipeline_index2pps_<region>_relationship_daily` |
| `MAP:map_poi__index_index_relationship` | `139062` | `map_poi.ods_pipeline_index2index_relationship_daily` | `index2index_table_etl` | `map_poi.dwd_pipeline_index2index_relationship_daily` | `map_poi.dwd_pipeline_index2index_<region>_relationship_daily` |
| `MAP:map_poi__index` | `135201` | `map_poi.app_map_poi__index_d` | `parse_index_hbase2hive` | `map_poi.app_pipeline_parse_map_poi__index_d` | `map_poi.app_pipeline_parse_map_poi__index_d` + `region` partition |
| `MAP:map_poi__ods` | - | - | - | - | - |
| `MAP:map_poi__ods_pp_mapping` | `139258` | `map_poi.tmp_pipeline_ods2pp_relationship_daily` | `hbase2hive_ods2pp_etl` | `map_poi.dwd_pipeline_ods2pp_relationship_daily` | `map_poi.dwd_pipeline_ods2pp_<region>_relationship_daily` |
| `MAP:map_poi__pp_layer` | `135202` | `map_poi.dwd_map_poi__pp_layer_d` | `parse_pp_hbase2hive` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d` | `map_poi.app_pipeline_parse_map_poi__pp_layer_d` + `region` partition |

Supported `<region>` suffixes in the sheet:

```text
id, my, vn, th, br, tw, ph, sg
```

Examples:

| Logical mapping | Region | Hive table |
| --- | --- | --- |
| PP -> Index | `VN` | `map_poi.dwd_pipeline_pp2index_vn_relationship_daily` |
| PP -> reverse index ids | `TH` | `map_poi.dwd_pipeline_pp2reverseindexids_th_relationship_daily` |
| Index -> PPs | `SG` | `map_poi.dwd_pipeline_index2pps_sg_relationship_daily` |
| Index -> Index | `BR` | `map_poi.dwd_pipeline_index2index_br_relationship_daily` |
| ODS -> PP | `PH` | `map_poi.dwd_pipeline_ods2pp_ph_relationship_daily` |

### Repository Evidence

| HBase table | Hive table | Evidence |
| --- | --- | --- |
| `MAP:map_poi__index` | `map_poi.app_map_poi__index_d` | [hbaseToHiveRegisterArgsProdEnv.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/hbaseToHiveRegisterArgsProdEnv.json:1) |
| `MAP:map_poi__pp_layer` | `map_poi.dwd_map_poi__pp_layer_d` | [hbaseToHiveRegisterArgsProdEnv.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/hbaseToHiveRegisterArgsProdEnv.json:1) |
| `MAP:map_poi__pp_index_relationship` | `map_poi.ods_pipeline_pp2index_relationship_daily` | [pp2index_hbaseToHiveRegisterArgsProdEnv.json](/Users/wei.hehw/cursor/pipeline-stream/src/main/resources/pp2index_hbaseToHiveRegisterArgsProdEnv.json:1) |
| `MAP:map_poi__index_pps_relationship` | `map_poi.dwd_pipeline_index2pps_sg_relationship_daily` | [sg-hbase-hive-backup-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-hbase-hive-backup-tasks.md:28) |
| `MAP:map_poi__index_index_relationship` | `map_poi.dwd_pipeline_index2index_sg_relationship_daily` | [sg-hbase-hive-backup-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-hbase-hive-backup-tasks.md:27) |
| `MAP:map_poi__pp_indexs_reverse_relationship` | `map_poi.dwd_pipeline_pp2reverseindexids_sg_relationship_daily` | [sg-hbase-hive-backup-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-hbase-hive-backup-tasks.md:30) |
| `MAP:map_poi__ods_pp_mapping` | `map_poi.dwd_pipeline_ods2pp_sg_relationship_daily` | [sg-hbase-hive-backup-tasks.md](/Users/wei.hehw/cursor/pipeline-stream/docs/runbooks/references/sg-hbase-hive-backup-tasks.md:26) |

`MAP:map_poi__ods` 在当前 sheet 里保留行位，但没有维护明确 Hive 解析落地表；查 ODS 原始 HBase 同步时优先确认当前 DataHub 注册或直接看 `accessConfig.json` 的 region split 配置。

## Table Details

## ODS

### HBase structure
- rowkey: `ods_id`
- column: `o:info`
- read/write code:
  - [ODSHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/access/ODSHbase.java:69)
  - [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:286)

### Parsed wrapper
外层统一是 [ODSContent.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/access/ODSContent.java:5)：

- `originContent`
- `debugInfo`
- `msgInfo`

其中：
- `originContent` 是 source-specific JSON 字符串
- `debugInfo` 带 trace/version
- `msgInfo` 带 source/messageType 等入口信息

### Inner source payload
常见 `originContent` 解析类：

- `user` -> `ODSUserSchema`
- `google` -> `ODSGoogleSchema`
- `here` -> `ODSHereSchema`
- `waze` -> `ODSWazeSchema`
- `poi_platform` -> `ODSPoiPlatformSchema`
- `risk` -> `ODSRiskSchema`
- `risk_seller` -> `ODSRisk_SellerSchema`
- `hot_fix` / `address_std` / `zipcode_std` -> `HotFixOdsSchema`
- `stvw` -> `ODSStvwSchema`
- `operation` -> `OperationOdsSchema`
- `data_mining` -> `ODSDataMiningSchema`
- `point_interpolation` -> `ODSPointinterpolationSchema`
- `interpolation` -> `ODSInterpolationSchema`
- `sg_official_zipcode` -> `ODSSGOfficialZipcode`

### Recommended Hive fields
建议 ODS Hive 视图先拆这些字段：

- `ods_id`
- `ods_json`
- `origin_content`
- `trace_id`
- `version`
- `source`
- `message_type`
- `region`

### SQL template
```sql
with raw as (
  select
    id as ods_id,
    o_info as ods_json,
    dt
  from your_ods_hive_table
  where dt = '${dt}'
),
base as (
  select
    ods_id,
    ods_json,
    get_json_object(ods_json, '$.originContent') as origin_content,
    get_json_object(ods_json, '$.debugInfo.trace_id') as trace_id,
    get_json_object(ods_json, '$.debugInfo.version') as version,
    get_json_object(ods_json, '$.msgInfo.source') as source,
    get_json_object(ods_json, '$.msgInfo.messageType') as message_type,
    get_json_object(ods_json, '$.msgInfo.region') as region
  from raw
)
select *
from base
where source = 'hot_fix';
```

## PP

### HBase structure
- rowkey: `pp_id`
- column: `s:info`
- read/write code:
  - [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:184)
  - [HbaseUtil.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/fusion/HbaseUtil.java:199)

### Parsed shape
解析类是 [PPSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/PPSchema.java:11)，本质上继承 `InfoSchema`，外加：

- `pp_id`
- `common_info`
- `poi_info`
- `address_info`
- `admin_info`
- `location_info`
- `extra_info`
- `debug_info`

### Most useful JSON paths
- `$.pp_id`
- `$.common_info.source_name`
- `$.common_info.source_version`
- `$.admin_info.admin_division.region`
- `$.admin_info.admin_division.admin_division_1.value`
- `$.admin_info.admin_division.admin_division_2.value`
- `$.admin_info.admin_division.admin_division_3.value`
- `$.admin_info.zipcode[0]`
- `$.address_info.formatted_address.id`
- `$.address_info.partial_formatted_address.id`
- `$.poi_info.name_info.name.id`
- `$.location_info.center.lat`
- `$.location_info.center.lon`
- `$.extra_info.completeness_type`
- `$.extra_info.master_address_pp_id`
- `$.debug_info.version`

### Recommended Hive fields
- `pp_id`
- `source_name`
- `region`
- `place_type`
- `poi_name`
- `fmt`
- `pfmt`
- `ad1`
- `ad2`
- `ad3`
- `zipcode`
- `lat`
- `lon`
- `completeness_type`
- `version`

### SQL template
```sql
with raw as (
  select
    id as pp_id,
    s_info as pp_json,
    dt
  from map_poi.dwd_map_poi__pp_layer_d
  where dt = '${dt}'
)
select
  pp_id,
  get_json_object(pp_json, '$.common_info.source_name') as source_name,
  get_json_object(pp_json, '$.admin_info.admin_division.region') as region,
  get_json_object(pp_json, '$.poi_info.name_info.name.id') as poi_name,
  get_json_object(pp_json, '$.address_info.formatted_address.id') as fmt,
  get_json_object(pp_json, '$.address_info.partial_formatted_address.id') as pfmt,
  get_json_object(pp_json, '$.admin_info.admin_division.admin_division_1.value') as ad1,
  get_json_object(pp_json, '$.admin_info.admin_division.admin_division_2.value') as ad2,
  get_json_object(pp_json, '$.admin_info.admin_division.admin_division_3.value') as ad3,
  get_json_object(pp_json, '$.location_info.center.lat') as lat,
  get_json_object(pp_json, '$.location_info.center.lon') as lon,
  get_json_object(pp_json, '$.extra_info.completeness_type') as completeness_type
from raw;
```

## Index

### HBase structure
- rowkey: `index_id`
- column: `s:info`
- read/write code:
  - [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:304)
  - [HbaseUtil.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/fusion/HbaseUtil.java:246)

### Parsed shape
解析类是 [IndexSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/IndexSchema.java:12)，结构和 `InfoSchema` 类似，但顶层 key 是 `index_id`。

### Most useful JSON paths
- `$.index_id`
- `$.common_info.source_name`
- `$.poi_info.name_info.name.id`
- `$.address_info.formatted_address.id`
- `$.address_info.partial_formatted_address.id`
- `$.admin_info.admin_division.region`
- `$.admin_info.admin_division.admin_division_1.value`
- `$.admin_info.admin_division.admin_division_2.value`
- `$.admin_info.admin_division.admin_division_3.value`
- `$.location_info.center.lat`
- `$.location_info.center.lon`
- `$.extra_info.pp_ids`
- `$.extra_info.master_pp_id`
- `$.extra_info.master_address_pp_id`
- `$.extra_info.master_pp_source`
- `$.extra_info.raw_address`
- `$.extra_info.completeness_type`

### Recommended Hive fields
- `index_id`
- `region`
- `master_pp_id`
- `master_address_pp_id`
- `master_pp_source`
- `pp_ids`
- `poi_name`
- `fmt`
- `pfmt`
- `ad1`
- `ad2`
- `ad3`
- `zipcode`
- `lat`
- `lon`
- `raw_address`

### SQL template
```sql
with raw as (
  select
    id as index_id,
    s_info as index_json,
    dt
  from map_poi.app_map_poi__index_d
  where dt = '${dt}'
)
select
  index_id,
  get_json_object(index_json, '$.admin_info.admin_division.region') as region,
  get_json_object(index_json, '$.poi_info.name_info.name.id') as poi_name,
  get_json_object(index_json, '$.address_info.formatted_address.id') as fmt,
  get_json_object(index_json, '$.admin_info.admin_division.admin_division_3.value') as ad3,
  get_json_object(index_json, '$.extra_info.master_pp_id') as master_pp_id,
  get_json_object(index_json, '$.extra_info.master_address_pp_id') as master_address_pp_id,
  get_json_object(index_json, '$.extra_info.pp_ids') as pp_ids
from raw;
```

## ODS -> PP Mapping

### HBase structure
- rowkey: `ods_id`
- column: `o:info`
- write: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:108)
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:125)

### Value shape
不是复杂 JSON，直接是 `pp_id` 字符串。

### SQL template
```sql
select
  id as ods_id,
  o_info as pp_id
from your_ods_pp_mapping_hive_table
where dt = '${dt}';
```

## Index -> PPs Relation

### HBase structure
- rowkey: `index_id`
- column: `r:info`
- producer: [HbaseWriteFunction.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/control/hbaseprocessfunction/HbaseWriteFunction.java:188)

### Parsed shape
[Index2PPSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/Index2PPSchema.java:8)

- `index_id`
- `pp_id_list`

### SQL template
```sql
select
  row as index_id,
  get_json_object(r_info, '$.index_id') as index_id_in_json,
  get_json_object(r_info, '$.pp_id_list') as pp_id_list_json
from your_index2pps_hive_table
where dt = '${dt}';
```

## PP -> Index Positive Relation

### HBase structure
- rowkey: `pp_id`
- column: `r:info`
- producer: [HbaseWriteFunction.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/control/hbaseprocessfunction/HbaseWriteFunction.java:218)

### Parsed shape
[PP2IndexPosRelSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/PP2IndexPosRelSchema.java:8)

- `pp_id`
- `index_id`

### Current Hive registration
- `map_poi.ods_pipeline_pp2index_relationship_daily`

### SQL template
```sql
select
  row as pp_id,
  get_json_object(r_info, '$.index_id') as index_id
from map_poi.ods_pipeline_pp2index_relationship_daily
where dt = '${dt}';
```

## PP -> reverse_index_ids

### HBase structure
- rowkey: `pp_id`
- column: `r:info`
- producer: [HbaseWriteFunction.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/control/hbaseprocessfunction/HbaseWriteFunction.java:201)

### Parsed shape
[PP2IndexNegRelSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/PP2IndexNegRelSchema.java:9)

- `pp_id`
- `reverse_index_ids`

### SQL template
```sql
select
  row as pp_id,
  get_json_object(r_info, '$.reverse_index_ids') as reverse_index_ids_json
from your_pp2index_reverse_hive_table
where dt = '${dt}';
```

## Index -> Index

### HBase structure
- rowkey: `old_index_id`
- column: `r:info`
- producer: [HbaseWriteFunction.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/control/hbaseprocessfunction/HbaseWriteFunction.java:383)

### Parsed shape
[Index2IndexSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/Index2IndexSchema.java:7)

- `indexId1`
- `indexId2`

语义：
- `indexId1 -> indexId2`
- 表示 `indexId1` 被合并到 `indexId2`

### SQL template
```sql
select
  row as old_index_id,
  get_json_object(r_info, '$.indexId1') as from_index_id,
  get_json_object(r_info, '$.indexId2') as to_index_id
from your_index2index_hive_table
where dt = '${dt}';
```

## NER Cache

### HBase structure
- rowkey:
  - 有的调用直接传现成 key
  - 有的调用是 `sha256(raw_address)`
- column: `s:info`
- read/write: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:219)

### Parsed shape
[NerSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/NerSchema.java:44)

常见结构：
- `err_num`
- `err_msg`
- `host`
- `result.entities`
- `result.formatted_address`
- `result.rest_info`

### SQL template
```sql
select
  row as ner_key,
  get_json_object(s_info, '$.err_num') as err_num,
  get_json_object(s_info, '$.result.formatted_address') as formatted_address,
  get_json_object(s_info, '$.result.entities') as entities_json
from your_ner_hive_table
where dt = '${dt}';
```

## Address Vector Cache

### HBase structure
- rowkey: `sha256(fmtAddress)[0:5] + '_' + fmtAddress`
- column: `s:info`
- read/write: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:339)

### Value shape
通常是向量字符串，不是结构化 JSON。

### Analysis use
更适合做：
- 是否命中缓存
- 某个 fmt 是否已有向量
- 同一个 fmt 是否被重复写入

不适合直接做复杂业务分析。

## VN fmt admin mapping

### HBase structure
- table key: `vn_fmt_admin_mapping_table`
- rowkey: `sha256(fmtAddress)`
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:372)

### Parsed shape
实际解析在 [FillPPSchemaVN.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/VNProcess/FillPPSchemaVN.java:1207)，字段至少包括：

- `admin_division_1`
- `admin_division_2`
- `admin_division_3`
- `admin_division_1_confidence`
- `admin_division_2_confidence`
- `admin_division_3_confidence`

### SQL use
适合查：
- 某个 fmt 是否命中 admin mapping
- mapping 是否改写了 ad1/ad2/ad3
- 置信度分布

## VN pp to filter

### HBase structure
- table key: `vn_pp_to_filter_table`
- rowkey: `pp_id`
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:383)

### Value shape
代码按字符串读取，没有额外 schema 类；通常把它当 filter reason / filter tag 看待。

## BR zipcode latlng mapping

### HBase structure
- table key: `br_zipcode_latlng_mapping_table`
- rowkey: `sha256(zipcode + '_' + ad1 + '_' + ad2)`
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:397)

### Analysis use
适合查：
- 某个 `zipcode+ad1+ad2` 是否命中坐标补全
- 标准化为什么用了 zipcode 映射坐标

## BR street latlng mapping

### HBase structure
- 实际仍读取 `br_zipcode_latlng_mapping_table`
- rowkey: `sha256(street key)`
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:410)

这是代码里的现状，不要只看方法名就以为它一定是另一张表。

## BR zipcode street mapping

### HBase structure
- table key: `br_zipcode_street_mapping_table`
- rowkey: `sha256(zipcode)[0:5] + '_' + zipcode`
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:423)

## SG official zipcode

### HBase structure
- table key: `sg_zipcode_table`
- rowkey: `sha256(zipcode)[0:5] + '_' + zipcode`
- column: `z:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:436)

### Analysis use
适合查：
- 某个 zipcode 是否有官方记录
- `sg_official_zipcode` source 为什么把 zipcode 改成某个值

## TH std address mapping

### HBase structure
- table key: `th_std_address_mapping_table`
- rowkey: 调用方直接给的 key
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:448)

### Analysis use
适合查：
- ad3 官方映射是否命中
- `TH` 为什么发生 admin3 修正

## ID llm fmt

### HBase structure
- table key: `id_llm_fmt_table`
- rowkey: `sha256(lower(original_address))`
- column: `s:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:459)

### Parsed shape
[llmFmtSchema.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/llmFmtSchema.java:8)

- `language_detection`
- `original_address`
- `poi`
- `zipcode`
- `fmtaddress`
- `PartialFmt`
- `extended_information`

### SQL template
```sql
select
  row as llm_key,
  get_json_object(s_info, '$.original_address') as original_address,
  get_json_object(s_info, '$.fmtaddress') as fmt,
  get_json_object(s_info, '$.PartialFmt') as pfmt,
  get_json_object(s_info, '$.zipcode') as zipcode
from your_id_llm_fmt_hive_table
where dt = '${dt}';
```

## BR std address mapping

### HBase structure
- table key: `br_std_address_mapping_table`
- rowkey: `sha256(lower(trim(raw_address)))`
- column: `r:info`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:475)

### Parsed shape
[BrStdAddressMapping.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/schema/BrStdAddressMapping.java:3)

- `raw`
- `partial_fmt`
- `ad3`
- `poi_name`

### SQL template
```sql
select
  row as raw_addr_key,
  get_json_object(r_info, '$.raw') as raw_address,
  get_json_object(r_info, '$.partial_fmt') as partial_fmt,
  get_json_object(r_info, '$.ad3') as ad3,
  get_json_object(r_info, '$.poi_name') as poi_name
from your_br_std_address_mapping_hive_table
where dt = '${dt}';
```

## ID/TH/BR latlng -> zipcode

### HBase structure
- table key:
  - `id_latlng_to_zipcode_mapping_table`
  - `th_latlng_to_zipcode_mapping_table`
  - `br_latlng_to_zipcode_mapping_table`
- rowkey:
  - `cache_key = geohash(lat, lon, 7)`
  - 如果有 prefix，则 `prefix + '_' + geohash`
  - 最终 rowkey 是 `sha256(cache_key)`
- column: `z:zipcode`
- read: [PPHbase.java](/Users/wei.hehw/cursor/pipeline-stream/src/main/java/com/shopee/map/standardization/PPHbase.java:491)

### Value shape
直接是 zipcode 字符串。

### SQL template
```sql
select
  row as geohash_key,
  z_zipcode as zipcode
from your_latlng_to_zipcode_hive_table
where dt = '${dt}';
```

## Recommended Derived Views
如果后面分析频繁，建议优先沉淀这几个二级 Hive 视图：

1. `vw_pipeline_pp_core`
- 从 `PP` 原表抽：
  - `pp_id`
  - `source_name`
  - `region`
  - `poi_name`
  - `fmt`
  - `pfmt`
  - `ad1/ad2/ad3`
  - `zipcode`
  - `lat/lon`
  - `completeness_type`
  - `version`

2. `vw_pipeline_index_core`
- 从 `Index` 原表抽：
  - `index_id`
  - `region`
  - `master_pp_id`
  - `master_address_pp_id`
  - `pp_ids`
  - `poi_name`
  - `fmt`
  - `pfmt`
  - `ad1/ad2/ad3`
  - `zipcode`
  - `lat/lon`

3. `vw_pipeline_ods_core`
- 从 `ODS` 原表抽：
  - `ods_id`
  - `source`
  - `message_type`
  - `region`
  - `version`
  - `trace_id`
  - `origin_content`

4. `vw_pipeline_pp_index_rel`
- 从 `PP -> Index` 和 `Index -> PPs` 关系表抽：
  - `pp_id`
  - `index_id`
  - `dt`

## Prompting Guide
后面如果你想让我直接产 SQL，建议描述里至少带上这 4 件事：

- 你要查哪类表：`ODS / PP / Index / relation / mapping`
- 你关心的主键：`ods_id / pp_id / index_id / raw_address / zipcode`
- 你要的过滤维度：`region / source / version / dt`
- 你想拿到什么结果：`明细 / 统计 / topN / join 结果`

例如：

- “基于 `PP` 表查 `ID` 区 `google_crawler` 最近 7 天 `ad3` 为空的占比”
- “基于 `Index` 表查 `master_address_pp_id` 缺失但 `pp_ids` 不为空的 case”
- “基于 `ODS + ODS->PP mapping + PP` 查某批 `ods_id` 最终落到哪个 `pp_id`”

## Caveats
- 关系表列族列名虽然默认是 `r:info`，但本质由 `ControlConfig` 注入；跨环境先看配置再写 SQL。
- `ODS.originContent` 是字符串套字符串，很多时候要先取出 `originContent`，再二次 `get_json_object`。
- `PP` / `Index` 中大量字段是 map 或 list，跨国家时不能只写 `.id` 路径；要看具体 lang_code。
- 一些 mapping/cache 表的 rowkey 是 hash，不带明文；如果分析需要反推命中，通常得在 SQL 里复现 hash 规则，或者先拿业务明文做旁路表。
