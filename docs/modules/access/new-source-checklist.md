# New Source Onboarding Checklist

## Purpose

接入新数据源前的必备条件检查。通过下游 Schema 和链路依赖，反推原始数据必须提供的字段。

## Minimum Required Fields

新 source 能跑通 access → standardization → control 全链路，至少需要：

| 含义 | 必须 | 常见字段名 | 下游依赖 |
|---|---|---|---|
| **唯一标识** | **必须** | `id`, `poi_id`, `order_id`, `hash_key` | unique_id 生成、HBase rowkey、去重 |
| **经度** | **必须** | `longitude`, `lon`, `lng` | 坐标处理、polygon 填充 |
| **纬度** | **必须** | `latitude`, `lat` | 同上 |

缺少唯一标识 → 无法去重、无法生成 ods_id
缺少经纬度 → 无法做坐标处理、polygon 填充、覆盖率统计

**详细要求请参考 `onboarding-spec.md` 的「原始数据字段要求」章节。**

### Hard Lessons From Recent Checks

- 用户已经提供原始 Hive 表时，第一步必须去 Data Suite 完成只读可接入分析；没有实际 `DESCRIBE` 和样例查询结果前，不输出最终接入方案。
- 原始表名或业务代号不是 Kafka 外层 `source`。`source` 必须能在 Java access 路由中找到，除非本次明确新增 Java 注册。
- 只有 `id + address/admin + grass_date` 的表，通常只是接入候选原始表，不能原样进入完整 pipeline。
- 缺少经纬度时，不要输出“可直接接入”；应要求 join 坐标、geocoding 补坐标，或由业务确认无坐标策略。
- 如果数据语义接近已有 `user/google/spx_driver/foody`，优先复用已有 source，并在 `content_str` 内增加子来源标识。

## Recommended Fields

| 含义 | 常见字段名 | 下游依赖 |
|---|---|---|
| **原始地址** | `raw_address`, `address`, `full_raw_address` | address_std 入参 |
| **省/州 (ad1)** | `admin_division_1`, `ad1`, `province`, `state` | 行政区划填充 |
| **市/区 (ad2)** | `admin_division_2`, `ad2`, `city` | 同上 |
| **县/镇 (ad3)** | `admin_division_3`, `ad3`, `district` | 同上 |
| **邮编** | `zipcode`, `postcode` | zipcode_std 分支 |
| **POI 名称** | `poi_name`, `name` | standardization 名称处理 |

## Field Mapping Reference

原始字段 → ODSSmSchema（复用模板） → 下游含义：

```
id                → id          → 原始唯一标识
(unique_id)       → unique_id   → preprocess 生成(hash id)
address           → raw_address → 原始地址文本
ad1/province      → ad1         → admin_division_1
ad2/city          → ad2         → admin_division_2
ad3/district      → ad3         → admin_division_3
lat/latitude      → latitude    → 纬度
lon/lng/longitude → longitude   → 经度
```

## Flink Registration Checklist

新 source 必须在 Java 侧注册，否则 Kafka 消息会被丢弃：

```
□ AccessUtil.java — 新增 public static final String Xxx = "xxx";
□ Core.java — 新增路由分支
□ Schema 类 — 新建或复用已有 Schema（ODSSmSchema 等）
```

验证方法：
```bash
grep '"source_name"' src/main/java/com/shopee/map/utils/AccessUtil.java
grep 'source_name' src/main/java/com/shopee/map/access/Core.java
```

## Preprocess Output Contract

preprocess 产物必须包含：

| 字段 | 类型 | 说明 |
|---|---|---|
| `content_str` | string | JSON 字符串，Flink 反序列化用 |
| `source` | string | 数据源名称 |
| `region` | string | 大写国家码 |
| `grass_date` | string | 数据日期 |

建议保留：`unique_id`, `full_raw_address`

## Kafka Message Contract

Producer 发送的消息必须包含：

| 字段 | 类型 | 说明 |
|---|---|---|
| `content_str` | string | JSON 字符串 |
| `source` | string | 数据源名称 |
| `region` | string | 大写国家码 |
| `version` | string | 时间戳，用于 trace |

## Quick Decision Guide

| 场景 | 是否需要 preprocess | 是否需要 routine producer | 是否需要 merge |
|---|---|---|---|
| 临时/一次性 | 否（直接读 Hive） | 否（用 non_routine） | 看需求 |
| 正式长期 | 是 | 是 | 是 |
| 字段直接匹配 Schema | 否 | 按需 | 按需 |
| 字段需要重组/拼装 | 是 | 按需 | 按需 |

## Existing Reusable Schemas

| Schema | 适用场景 |
|---|---|
| `ODSSmSchema` | 平铺字段：id, raw_address, ad1~3, lat, lon |
| `ODSUserSchemaTH` | user 源：id, unique_id, address, lat, lon, admin_filled |
| `ODSGoogleSchema` | google 源：place_id, geometry, address_components |
| `GrabCrawlerSchema` | grab 源：poiID, address, lat, lon, polygon |
| `ODSStvwSchema` | 街景：unique_id, index_id, pp_schema(嵌套) |

新 source 优先复用 `ODSSmSchema`，字段不匹配时再新建。

## New Schema Creation Guide

新建 Schema 类必须遵循以下规范：

### 1. 继承 ODSAbstractSource

```java
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ODSXxxSchema extends ODSAbstractSource {
    // 字段定义
}
```

### 2. 实现所有抽象方法

```java
@Override
public String provideRawId() {
    return uniqueId;  // 返回唯一标识
}

@Override
public PPSchema transPP() {
    return null;  // 通常返回null
}

@Override
public Map<String, String> buildStandardParam() {
    return null;  // 通常返回null
}

@Override
public Double getLat() {
    return latitude;  // 返回纬度
}

@Override
public Double getLon() {
    return longitude;  // 返回经度
}

@Override
public String getPlaceName() {
    return address;  // 返回地址或名称
}
```

### 3. @SerializedName 使用规范

只有 JSON 字段名与 Java 字段名不一致时才需要加 `@SerializedName`：

```java
// JSON: unique_id, Java: uniqueId → 需要映射
@SerializedName("unique_id")
private String uniqueId = "";

// JSON: latitude, Java: latitude → 不需要
private double latitude = 0.0;
```

常见需要映射的场景：
- JSON 下划线命名 → Java 驼峰命名
- 字段名完全不同的特殊情况

### 4. 字段类型规范

- 使用 `private` 修饰符
- 基本类型 `double` 代替 `Double`（除非需要区分null）
- 字段设置默认值（`""`, `0.0`）

## Unique ID Generation Patterns

当原始数据缺少唯一标识时，采用组合字段 hash 方案：

### 单行数据
```python
unique_id = md5(concat(
    field1, field2, field3, ...
))
```

### 拆行数据（buyer/seller）
```python
# 原始行唯一键
original_unique_id = md5(concat(all_fields))

# 拆行后唯一键
buyer_unique_id = md5(concat(original_unique_id, "buyer"))
seller_unique_id = md5(concat(original_unique_id, "seller"))
```

## Buyer/Seller Split Pattern

当数据同时包含 buyer 和 seller 信息时，需要拆行处理：

### 原始数据
```
id | buyer_lat | buyer_lon | buyer_address | seller_lat | seller_lon | seller_address
1  | 1.0       | 2.0       | addr_b        | 3.0        | 4.0        | addr_s
```

### 拆行后
```
unique_id      | original_id | latitude | longitude | address  | row_type
md5(...buyer)  | 1           | 1.0      | 2.0       | addr_b   | buyer
md5(...seller) | 1           | 3.0      | 4.0       | addr_s   | seller
```

### Preprocess 示例
```python
# 拆行：buyer行
buyer_df = df.select(
    F.md5(F.concat(F.col("original_unique_id"), F.lit("buyer"))).alias("unique_id"),
    F.col("id").alias("original_id"),
    F.col("buyer_lat").cast("double").alias("latitude"),
    F.col("buyer_lon").cast("double").alias("longitude"),
    F.col("buyer_address").alias("address"),
    F.lit("buyer").alias("row_type")
)

# 拆行：seller行
seller_df = df.select(
    F.md5(F.concat(F.col("original_unique_id"), F.lit("seller"))).alias("unique_id"),
    F.col("id").alias("original_id"),
    F.col("seller_lat").cast("double").alias("latitude"),
    F.col("seller_lon").cast("double").alias("longitude"),
    F.col("seller_address").alias("address"),
    F.lit("seller").alias("row_type")
)

# 合并
result_df = buyer_df.union(seller_df)
```

## Related Docs

- [onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/onboarding-spec.md)
- [decision-rules.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/decision-rules.md)
- [field-contracts.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/field-contracts.md)
- [hot-fix-onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/hot-fix-onboarding-spec.md)
