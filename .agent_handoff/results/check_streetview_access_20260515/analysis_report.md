# check_streetview_access_20260515 接入分析

## 执行状态

- 状态: 部分完成，Data Suite manual task 已创建，`DESCRIBE` 已成功，带 `grass_date` 的样例查询失败，无分区样例查询仍在等待。
- Folder: `Manual Tasks/wei.hehw/hermes/`
- Task: `check_streetview_access_20260515`
- Table: `dev_map_poi.tmp_vincent_streetview_online_version_202603013`
- Check date: `2026-05-15`

## SQL 执行结果

| SQL | 状态 | 结论 |
| --- | --- | --- |
| `DESCRIBE dev_map_poi.tmp_vincent_streetview_online_version_202603013;` | 成功 | 返回 `unique_id`, `index_id`, `pp_schema` 三个字段 |
| `SELECT * ... WHERE grass_date = '2026-03-13' LIMIT 10;` | 失败 | 表结构中没有 `grass_date`，Presto 报 `Column 'grass_date' cannot be resolved` |
| `SELECT * ... LIMIT 10;` | 已提交，等待中 | 语法和表权限检查通过，但观察窗口内没有样例结果页签 |

## 表结构判断

| 字段 | 类型 | 接入含义 |
| --- | --- | --- |
| `unique_id` | `varchar` | 可作为 stvw 原始数据唯一标识候选 |
| `index_id` | `varchar` | 可用于绑定已有 pipeline index；为空时可能走自然入库 |
| `pp_schema` | Data Suite visible result did not render type | 需要确认是否为 pp 嵌套结构或 JSON 字符串 |

## 已发现的代码依据

### 1. 仓库中已有 stvw 相关代码

**文件**: `access_tools/producer/src/access_producer/non_routine/id_send_access_kafka.py`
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

**结论**: 该表已被用于 ID 区域的 stvw 数据接入。

### 2. stvw 源的 Java 注册状态

**文件**: `src/main/java/com/shopee/map/utils/AccessUtil.java`
```java
public static final String Stvw = "stvw";
```

**文件**: `src/main/java/com/shopee/map/access/Core.java`
```java
// stvw：数据格式 pp，可选 index_id；不为空则绑定指定 index，为空则自然入库
else if (source.equals(AccessUtil.Stvw)) {
    MsgInfo msgInfo = ODSStvw.process(inputMessage);
    if (msgInfo != null) {
        return msgInfo;
    }
}
```

**结论**: stvw 源已在 Java 侧注册，有专用处理逻辑。

### 3. stvw 源的 Schema 要求

**文件**: `src/main/java/com/shopee/map/schema/ODSStvwSchema.java`
```java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ODSStvwSchema {
    /**
     * 唯一 id = version_id + link_id + panoid_id + 唯一索引，算法侧必填，用于生成 ods_id
     */
    private String unique_id = "";
    
    /**
     * 需要绑定 stvw 数据的 index_id；为空则自然入库
     */
    private String index_id = "";
    
    /**
     * pp 结构，算法侧字段名为 pp_schema
     */
    @SerializedName(value = "pp_schema", alternate = "pp")
    private PPSchema pp;
}
```

**结论**: stvw 需要三个字段：
- `unique_id`，必填
- `index_id`，可选
- `pp_schema` 或 `pp`，嵌套结构

### 4. stvw 源的处理逻辑

**文件**: `src/main/java/com/shopee/map/access/ODSStvw.java`
- `unique_id` 必填，用于生成 `ods_id`
- `index_id` 不为空 → `hot_fix_update`（绑定指定簇）
- `index_id` 为空 → `new_poi`（自然入库）
- 本期仅支持 ID 国家

## 接入条件分析

| 检查项 | 状态 | 说明 |
| --- | --- | --- |
| Java 注册 | 已注册 | `AccessUtil.Stvw = "stvw"`，`Core.java` 有路由 |
| Schema 定义 | 已定义 | `ODSStvwSchema` 包含 `unique_id`, `index_id`, `pp_schema` |
| 已有接入示例 | 已有 | `id_send_access_kafka.py` 中已直接读取该表 |
| 稳定唯一 ID | 基本满足 | 表结构有 `unique_id`，但本次没有样例行，唯一性未验证 |
| index 绑定字段 | 基本满足 | 表结构有 `index_id` |
| region/source/version | 表内不满足 | 需要 producer 外挂常量，例如 `region`, `source`, `version` |
| grass_date 分区 | 不满足 | `DESCRIBE` 未见 `grass_date`，带条件查询失败 |
| POI 必要字段 | 需解析确认 | 可见字段没有名称、地址、经纬度；应在 `pp_schema` 内 |
| 接入路径 | 倾向 non-routine stvw | 该表已存在 ID non-routine producer 示例 |

## 接入建议

如果目标仍是 ID 区域：
- 可优先复用现有 `id_send_access_kafka.py` 中的 stvw 接入模式。
- 需要确认 `pp_schema` 的实际内容可被 `ODSStvwSchema` 解析。

如果要扩展到 SG 或其他区域：
- 不建议直接把 `region` 改成 `SG` 后上线。
- 先确认 stvw Java 处理逻辑是否支持目标国家；当前已有代码注释指向“本期仅支持 ID”。
- 如果业务确认支持，再在对应 region 的 non-routine producer 中补充 `region`, `source="stvw"`, `version`。

如果 `pp_schema` 实际不是可直接解析的 pp 结构：
- 需要新增 preprocess 或字段映射，把原始字段构造成 `ODSStvwSchema` 期望的 `unique_id`, `index_id`, `pp_schema/pp`。

## 待确认信息

1. `pp_schema` 的真实类型和样例内容。
2. `unique_id` 是否非空且唯一。
3. `index_id` 为空/非空比例，决定自然入库和绑定更新占比。
4. 目标接入 region 是否仍为 ID；如果不是，需要确认 Java 侧 stvw 国家限制。
5. 无分区 `SELECT * LIMIT 10` 是否最终返回，或是否需要让表 owner 提供更轻量的样例查询方式。

## 下一步行动

建议继续在 Data Suite 中只读执行以下轻量查询，避免扫全表：

```sql
SELECT unique_id, index_id, pp_schema
FROM dev_map_poi.tmp_vincent_streetview_online_version_202603013
LIMIT 3;
```

拿到样例后重点检查：
- `unique_id` 是否为空。
- `index_id` 是否为空，以及是否符合绑定策略。
- `pp_schema` 是否能被 `ODSStvwSchema` 解析成 `PPSchema`。

## 结论

当前表结构与 stvw 接入的核心 schema 基本对齐：`unique_id`, `index_id`, `pp_schema` 都存在；同时仓库已有读取该表的 ID non-routine producer 示例。

但本次还不能判定“可直接接入上线”，主要缺口是样例行未返回、`pp_schema` 类型和内容未确认、表内没有 `grass_date/region/source/version`。建议把它作为 stvw non-routine 接入候选，下一步先拿 3 条样例验证 `pp_schema` 可解析性，再决定是否直接复用现有 producer。
