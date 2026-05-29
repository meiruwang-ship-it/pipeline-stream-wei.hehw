# PPSchema Structure

## Purpose

整理 `src/main/java/com/shopee/map/schema/PPSchema.java` 的真实结构，方便：

- 看懂 `FillPPSchema*` 最终在拼什么
- 判断上游 `pp_schema / pp` 嵌套结构是否能被标准化正确解析
- 分析 `stvw`、hot-fix、risk 等链路里的 PP 结构

## Source Of Truth

主要代码来源：

- `src/main/java/com/shopee/map/schema/PPSchema.java`
- `src/main/java/com/shopee/map/schema/InfoSchema.java`
- `src/main/java/com/shopee/map/schema/Region.java`

说明：

- `PPSchema` 继承自 `InfoSchema`
- 真正的大部分字段都定义在 `InfoSchema`
- `PPSchema` 自己新增的核心字段只有 `pp_id`

## Inheritance

```text
PPSchema
  └─ extends InfoSchema
```

## Top-Level Fields

`PPSchema` 的顶层字段可以理解成：

| Field | Type | Notes |
| --- | --- | --- |
| `pp_id` | `String` | PP 主键 |
| `is_deleted` | `boolean` | 是否已删除 |
| `place_type` | `int` | 点类型 |
| `extra_info` | `Map<String, String>` | 扩展字段，很多链路特例都写在这里 |
| `common_info` | `CommonInfo` | 来源、置信度、版权信息 |
| `poi_info` | `PoiInfo` | POI 名称和类目 |
| `address_info` | `AddressInfo` | fmt、pfmt、raw address、结构化地址组件 |
| `admin_info` | `AdminInfo` | zipcode 和 admin division |
| `location_info` | `LocationInfo` | 坐标与 geometry |
| `debug_info` | `DebugInfo` | trace、健康检查、版本、message_type、时间戳 |

## Field Tree

```text
PPSchema
├─ pp_id: String
├─ is_deleted: boolean
├─ place_type: int
├─ extra_info: Map<String, String>
├─ common_info
│  ├─ confidence: int
│  ├─ copyright: boolean
│  ├─ source_name: String
│  └─ source_version: String
├─ poi_info
│  ├─ name_info
│  │  ├─ name: Map<lang_code, String>
│  │  └─ alias_name: Set<{value, lang_code}>
│  └─ category
│     ├─ value: String
│     └─ code: String
├─ address_info
│  ├─ formatted_address: Map<lang_code, String>
│  ├─ partial_formatted_address: Map<lang_code, String>
│  ├─ alias_formatted_address: Set<{value, lang_code}>
│  ├─ address_component
│  │  ├─ area_info: Map<area_key, Map<lang_code, AreaValue>>
│  │  ├─ street_info: Map<street_key, Map<lang_code, StreetValue>>
│  │  ├─ building_number: String
│  │  ├─ house_number: String
│  │  ├─ floor_number: String
│  │  ├─ room_number: String
│  │  └─ others: Map<String, String>
│  └─ raw_address: Set<{value, lang_code}>
├─ admin_info
│  ├─ zipcode: List<String>
│  └─ admin_division
│     ├─ region: String
│     ├─ admin_division_1..8: {value}
├─ location_info
│  ├─ center
│  │  ├─ confidence: int
│  │  ├─ lat: double
│  │  └─ lon: double
│  └─ geometry: String
└─ debug_info
   ├─ trace_id: List<String>
   ├─ health_check: List<String>
   ├─ ctime: long
   ├─ mtime: long
   ├─ message_type: String
   └─ version: String
```

## Detailed Notes

### 1. `extra_info`

`extra_info` 是标准化里最灵活、也最容易“越用越大”的字段。

常见用途：

- `completeness_type`
- `admin_division_*_confidence`
- `extent_only_need_std`
- `filtered`
- `polygon`
- `stvw_index_id`
- `zipcode_std_updated`
- `id_llm_fmt_replace`

很多业务分支不会改主结构，而是把标记塞到 `extra_info`。

### 2. `common_info`

核心是：

- `confidence`
- `source_name`
- `source_version`

标准化里很多 source-specific 逻辑最终都会体现在这里。

### 3. `poi_info`

#### `name_info.name`

是一个多语言 map，例如：

```json
{
  "id": "Warung Makan Sederhana",
  "en": "Warung Makan Sederhana"
}
```

#### `alias_name`

是一个集合，元素结构为：

```json
{
  "value": "alias text",
  "lang_code": "id"
}
```

### 4. `address_info`

这是 `PPSchema` 里最复杂的部分。

#### `formatted_address`

完整格式化地址，多语言 map：

```json
{
  "id": "Jalan X No. 1, Jakarta, Indonesia"
}
```

#### `partial_formatted_address`

部分格式化地址，多语言 map，通常更偏“街道级 / 门牌级”。

#### `alias_formatted_address`

与 `alias_name` 类似，也是 `{value, lang_code}` 集合。

#### `raw_address`

保存原始地址文本，结构同样是 `{value, lang_code}` 集合。

#### `address_component`

结构化地址组件分成两大类：

- `area_info`
- `street_info`

以及若干平铺编号字段：

- `building_number`
- `house_number`
- `floor_number`
- `room_number`

##### `area_info`

类型：

```text
Map<String, Map<String, AreaValue>>
```

外层 key 常见如：

- `area_1`
- `area_2`
- `area_3`
- `area_4`

内层 key 是语言码，例如：

- `id`
- `th`
- `vi`
- `ph`
- `ms`
- `en`
- `pt`
- `tw`

`AreaValue` 结构：

| Field | Type |
| --- | --- |
| `value` | `String` |
| `lang_code` | `String` |
| `area_number` | `String` |
| `tag` | `String` |

##### `street_info`

类型：

```text
Map<String, Map<String, StreetValue>>
```

外层 key 常见如：

- `street_1`
- `street_2`

`StreetValue` 结构：

| Field | Type |
| --- | --- |
| `street_name` | `String` |
| `lang_code` | `String` |
| `street_number` | `String` |
| `tag` | `String` |
| `value` | `String` |

##### `others`

一个兜底 map，用于放不适合单独抽字段的小众组件。

### 5. `admin_info`

#### `zipcode`

是 `List<String>`，但很多代码默认只取第一个。

#### `admin_division`

包含：

- `region`
- `admin_division_1`
- `admin_division_2`
- `admin_division_3`
- `admin_division_4`
- `admin_division_5`
- `admin_division_6`
- `admin_division_7`
- `admin_division_8`

每个 `admin_division_n` 结构都只是：

```json
{
  "value": "xxx"
}
```

### 6. `location_info`

#### `center`

| Field | Type |
| --- | --- |
| `confidence` | `int` |
| `lat` | `double` |
| `lon` | `double` |

#### `geometry`

`String` 类型，通常放 polygon / geometry 文本。

### 7. `debug_info`

标准化链路里经常会把过程信息放这里：

| Field | Type | Notes |
| --- | --- | --- |
| `trace_id` | `List<String>` | trace 链 |
| `health_check` | `List<String>` | filter/校验结果 |
| `ctime` | `long` | 创建时间 |
| `mtime` | `long` | 修改时间 |
| `message_type` | `String` | PP 侧 message type |
| `version` | `String` | 版本 |

## Region And Language Code

很多 getter 都要求传 `lang_code`，而语言码通常来自：

- `Region.getLangCode(region)`

当前映射关系：

| Region | Lang Code |
| --- | --- |
| `ID` | `id` |
| `TH` | `th` |
| `PH` | `ph` |
| `VN` | `vi` |
| `MY` | `ms` |
| `BR` | `pt` |
| `TW` | `tw` |
| `SG` | `en` |
| `PH_Risk` | `ph` |
| `TH_Risk` | `th` |
| `ID_Risk` | `id` |
| `VN_Risk` | `vi` |

## Common Getter Methods In `PPSchema`

`PPSchema` 本身除了字段，还定义了很多便捷 getter，常见的有：

- `GetCountry()`
- `GetAdmin1() ... GetAdmin5()`
- `GetZipcode()`
- `GetHouseNum()`
- `GetFormattedAddress(region)`
- `GetPoiName(region)`
- `getFormattedAddress(lang_code)`
- `getPartialFormattedAddress(lang_code)`
- `getPoiName(lang_code)`
- `getStreetName(street, lang_code)`
- `getStreetNumber(street, lang_code)`
- `getArea(area, lang_code)`
- `getLat()`
- `getLng()`
- `getRawAddress()`
- `importantColumnEquals(oldPPSchema)`

注意：

- 代码里同时存在 `GetXxx` 和 `getXxx` 两套风格
- 一些 `GetXxx(region)` 是 region-aware 的旧风格 helper
- 新逻辑通常更多直接走 `lang_code`

## Important Equality Rule

`importantColumnEquals(oldPPSchema)` 判断这几个关键部分是否完全一致：

- `poi_info`
- `address_info`
- `place_type`
- `location_info`

也就是说，它不是整个 PP 全字段比较，而是偏“核心业务字段是否变化”。

## Minimal JSON Skeleton

下面是一个最小可读骨架，不代表所有字段都必须非空：

```json
{
  "pp_id": "01IDabc123",
  "is_deleted": false,
  "place_type": 0,
  "extra_info": {},
  "common_info": {
    "confidence": 90,
    "copyright": false,
    "source_name": "user",
    "source_version": "20260518-1200"
  },
  "poi_info": {
    "name_info": {
      "name": {
        "id": "Contoh POI"
      },
      "alias_name": []
    },
    "category": {
      "value": "",
      "code": ""
    }
  },
  "address_info": {
    "formatted_address": {
      "id": "Jalan Contoh No. 1, Jakarta, Indonesia"
    },
    "partial_formatted_address": {
      "id": "Jalan Contoh No. 1"
    },
    "alias_formatted_address": [],
    "address_component": {
      "area_info": {},
      "street_info": {},
      "building_number": "",
      "house_number": "1",
      "floor_number": "",
      "room_number": "",
      "others": {}
    },
    "raw_address": [
      {
        "value": "jalan contoh no 1 jakarta",
        "lang_code": "id"
      }
    ]
  },
  "admin_info": {
    "zipcode": [
      "12345"
    ],
    "admin_division": {
      "region": "ID",
      "admin_division_1": {
        "value": "DKI Jakarta"
      },
      "admin_division_2": {
        "value": "Jakarta Selatan"
      },
      "admin_division_3": {
        "value": ""
      },
      "admin_division_4": {
        "value": ""
      },
      "admin_division_5": {
        "value": ""
      },
      "admin_division_6": {
        "value": ""
      },
      "admin_division_7": {
        "value": ""
      },
      "admin_division_8": {
        "value": ""
      }
    }
  },
  "location_info": {
    "center": {
      "confidence": 90,
      "lat": -6.2,
      "lon": 106.8
    },
    "geometry": ""
  },
  "debug_info": {
    "trace_id": [],
    "health_check": [],
    "ctime": 0,
    "mtime": 0,
    "message_type": "new_poi",
    "version": "20260518-1200"
  }
}
```

## Practical Reading Tips

- 看标准化产物时，先看：
  - `pp_id`
  - `common_info`
  - `address_info.formatted_address`
  - `admin_info`
  - `location_info.center`
  - `extra_info`
- 看 `stvw` / hot-fix / polygon 这类特殊源时，`extra_info` 往往比主结构更关键
- 看 filter 或 route 异常时，`debug_info` 和 `extra_info` 都值得一起看
