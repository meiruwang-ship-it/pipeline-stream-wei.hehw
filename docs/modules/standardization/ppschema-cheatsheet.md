# PPSchema Cheatsheet

## Purpose

给排查和读 trace 时快速查字段路径用，不展开解释全部结构。

完整结构请看：

- [ppschema-structure.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-structure.md)

## Top-Level Keys

```text
pp_id
is_deleted
place_type
extra_info
common_info
poi_info
address_info
admin_info
location_info
debug_info
```

## Most Useful Paths

### Identity

| Meaning | Path |
| --- | --- |
| PP id | `pp_id` |
| Source name | `common_info.source_name` |
| Source version | `common_info.source_version` |
| Place type | `place_type` |
| Deleted flag | `is_deleted` |

### Confidence / Location

| Meaning | Path |
| --- | --- |
| PP confidence | `common_info.confidence` |
| Center confidence | `location_info.center.confidence` |
| Latitude | `location_info.center.lat` |
| Longitude | `location_info.center.lon` |
| Geometry / polygon text | `location_info.geometry` |

### POI

| Meaning | Path |
| --- | --- |
| Main name map | `poi_info.name_info.name` |
| Alias names | `poi_info.name_info.alias_name` |
| Category text | `poi_info.category.value` |
| Category code | `poi_info.category.code` |

### Address

| Meaning | Path |
| --- | --- |
| Full formatted address | `address_info.formatted_address` |
| Partial formatted address | `address_info.partial_formatted_address` |
| Raw address set | `address_info.raw_address` |
| Alias formatted addresses | `address_info.alias_formatted_address` |
| Building number | `address_info.address_component.building_number` |
| House number | `address_info.address_component.house_number` |
| Floor number | `address_info.address_component.floor_number` |
| Room number | `address_info.address_component.room_number` |
| Address misc map | `address_info.address_component.others` |

### Street / Area Components

| Meaning | Path |
| --- | --- |
| area map | `address_info.address_component.area_info` |
| street map | `address_info.address_component.street_info` |
| `area_1` in `id` | `address_info.address_component.area_info.area_1.id` |
| `street_1` in `en` | `address_info.address_component.street_info.street_1.en` |

### Admin

| Meaning | Path |
| --- | --- |
| Region | `admin_info.admin_division.region` |
| Zipcode list | `admin_info.zipcode` |
| Admin1 | `admin_info.admin_division.admin_division_1.value` |
| Admin2 | `admin_info.admin_division.admin_division_2.value` |
| Admin3 | `admin_info.admin_division.admin_division_3.value` |
| Admin4 | `admin_info.admin_division.admin_division_4.value` |
| Admin5 | `admin_info.admin_division.admin_division_5.value` |

### Debug / Routing

| Meaning | Path |
| --- | --- |
| Trace ids | `debug_info.trace_id` |
| Health check list | `debug_info.health_check` |
| Message type | `debug_info.message_type` |
| Version | `debug_info.version` |
| Create time | `debug_info.ctime` |
| Modify time | `debug_info.mtime` |

## Common `extra_info` Keys

这些不是固定 schema 字段，但在标准化里很常见：

```text
completeness_type
filtered
extent_only_need_std
polygon
stvw_index_id
zipcode_std_updated
id_llm_fmt_replace
copy_from_pp_id
admin_division_1_confidence
admin_division_2_confidence
admin_division_3_confidence
```

## Common Getter To Field Mapping

| Getter | Actual Field |
| --- | --- |
| `GetCountry()` | `admin_info.admin_division.region` |
| `GetZipcode()` | `admin_info.zipcode[0]` |
| `GetHouseNum()` | `address_info.address_component.house_number` |
| `GetFormattedAddress(region)` | `address_info.formatted_address[lang_code]` |
| `GetPoiName(region)` | `poi_info.name_info.name[lang_code]` |
| `getRawAddress()` | first item of `address_info.raw_address` |
| `getLat()` | `location_info.center.lat` |
| `getLng()` | `location_info.center.lon` |

## Region -> Lang Code Quick Map

| Region | Lang |
| --- | --- |
| `ID` | `id` |
| `TH` | `th` |
| `PH` | `ph` |
| `VN` | `vi` |
| `MY` | `ms` |
| `BR` | `pt` |
| `TW` | `tw` |
| `SG` | `en` |

## Fast Debug Checklist

看一条 PP 时，通常先扫这几个位置：

1. `pp_id`
2. `common_info.source_name`
3. `debug_info.message_type`
4. `address_info.formatted_address`
5. `admin_info.admin_division.region`
6. `location_info.center`
7. `extra_info`
