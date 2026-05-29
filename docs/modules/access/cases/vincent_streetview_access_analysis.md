# dev_map_poi.tmp_vincent_streetview_online_version_202603013 接入条件分析

## 1. 基本信息

- **表名**: `dev_map_poi.tmp_vincent_streetview_online_version_202603013`
- **上游名称**: `vincent_streetview_online`
- **拟接入 source**: `stvw`
- **创建者**: vincent
- **类型**: 临时表
- **可能日期**: `2026-03-13`
- **数据规模**: 代码样例中标注约 `698139`

## 2. 关键仓库事实

这份分析基于当前仓库事实，不再把以下内容当作待确认假设：

- `stvw` 已在 Java 中注册
- 仓库已有 `stvw` 相关 schema 和处理逻辑
- 仓库已有可直接参考的发送样例

相关依据：

- `docs/modules/access/source-contracts.md`
- `docs/modules/access/onboarding-spec.md`
- `src/main/java/com/shopee/map/utils/AccessUtil.java`
- `src/main/java/com/shopee/map/access/Core.java`
- `access_tools/producer/src/access_producer/non_routine/id_send_access_kafka.py`

## 3. stvw 源特点

根据仓库文档与现有代码，`stvw` 不是普通 address/raw source，而是偏算法侧结构化 payload：

- 需要 `unique_id`
- 可选 `index_id`
- 需要 `pp_schema` 或 `pp` 嵌套结构
- `index_id` 不为空时可走绑定指定 index 的路径

因此，分析重点不是“是否像普通 google/user 一样接”，而是：

1. 这张表是否已经满足 `stvw` 的嵌套结构要求
2. 是否可以直接复用现有 `stvw` 发送方式
3. region 是否与现有发送脚本一致

## 4. 已有样例

仓库中已有直接从该表发送的例子：

```python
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

这说明至少在当前仓库语境下：

- 这张表已经被当作 `ID + stvw` 非例行发送样例使用
- “是否需要先确认 stvw 已注册”不是当前主问题
- 更值得确认的是表字段是否始终满足 `stvw` schema，以及这次任务是不是仍然走 `ID` 场景

## 5. 需要验证的点

即便已有样例，仍建议确认：

1. **表结构**
   是否真的包含 `stvw` 需要的关键字段与嵌套结构
2. **样例数据**
   `pp_schema` / `pp` 是否完整，不是半结构或字符串残片
3. **region**
   这次任务是否仍然是 `ID`
4. **用途**
   是一次性 non-routine，还是要沉淀成正式链路

## 6. 接入路径判断

当前更合理的优先判断是：

1. **若只是一次性发送**
   优先参考现有 `id_send_access_kafka.py` 中的 `stvw` 片段
2. **若需要长期接入**
   再考虑是否需要沉淀为更正式的 preprocess / producer 路径
3. **若目标 region 不是 ID**
   不应直接套用现有样例，需要重新核对该 region 的 access 覆盖与处理逻辑

## 7. 结论

这份案例更适合作为“已有 `stvw` 非例行发送事实”的参考，而不是“从零判断 stvw 是否可接”的空白模板。

当前最重要的不是再确认 `stvw` 是否存在，而是确认：

- 这次任务的目标 region
- 这张表的实际字段结构
- 是一次性发送还是长期接入
