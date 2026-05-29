# Map POI HBase 表映射

## 表结构总览

| 表名 | 说明 | Row Key | Column Family:Qualifier |
|------|------|---------|------------------------|
| MAP:map_poi__ods_<region> | ODS原始数据 | ods_id | o:info |
| MAP:map_poi__ods_pp_mapping_<region> | ODS到PP映射 | ods_id | o:info |
| MAP:map_poi__pp_layer_<region> | PP层数据 | pp_id | s:info |
| MAP:map_poi__pp_index_relationship_<region> | PP到Index正向关系 | pp_id | r:info |
| MAP:map_poi__index_<region> | Index层数据 | index_id | s:info |
| MAP:map_poi__index_pps_relationship_<region> | Index到PPs逆向关系 | index_id | r:info |
| MAP:map_poi__index_index_relationship_<region> | Index到Index merge关系 | index_id | r:info |
| MAP:map_poi__pp_indexs_reverse_relationship_<region> | PP到Indexs反向关系（历史） | pp_id | r:info |
| MAP:map_poi__index | SG_LLM Index层数据（不带地区后缀） | index_id | s:info |

## 地区后缀

| Region | 后缀 |
|--------|------|
| ID | _id |
| SG | _sg |
| VN | _vn |
| BR | _br |
| TH | _th |
| MY | _my |
| TW | _tw |
| PH | _ph |

## 数据结构示例

### PP Layer (s:info)

```json
{
  "pp_id": "19IDGwbEYLhX48DePe",
  "source": "google",
  "region": "ID",
  "formatted_address": "Jl. Sudirman No.1, Jakarta",
  "raw_address": "Jl. Sudirman No.1",
  "admin_divisions": ["Jakarta", "DKI Jakarta"],
  "zipcode": "12190",
  "lat": -6.2088,
  "lon": 106.8456,
  "trace_id": "xxx",
  "is_deleted": false
}
```

### PP-Index Relationship (r:info)

```json
{
  "pp_id": "19IDGwbEYLhX48DePe",
  "index_id": "20IDA9RGpPIQwnwbb2"
}
```

### Index-PPs Relationship (r:info)

```json
{
  "index_id": "20IDA9RGpPIQwnwbb2",
  "pp_id_list": ["19IDGwbEYLhX48DePe", "a2IDQM9VRjTVrL0ad7"]
}
```

### Index-Index Merge Relationship (r:info)

```json
{
  "indexId1": "deleted_index_id",
  "indexId2": "retained_index_id"
}
```

## 业务含义

- **ODS**: 原始数据层，存储上游原始POI数据
- **PP**: Point of Interest层，经过标准化处理的POI
- **Index**: 索引层，用于聚合多个相关的PP
- **Relationship**: 关系层，记录PP和Index之间的绑定关系

## 状态码说明

| status_code | 含义 |
|-------------|------|
| 0 | 读取成功 |
| 非0 | 读取失败，查看error_msg |
