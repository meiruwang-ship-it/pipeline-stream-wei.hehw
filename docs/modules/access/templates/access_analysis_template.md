# 新数据源接入分析模板

## 使用前先确认

- 先读 `docs/modules/access/new-source-checklist.md`
- 再读 `docs/modules/access/onboarding-spec.md`
- 如 source 特殊，再读 `docs/modules/access/source-contracts.md`
- 不要在未核对 Java 路由前，默认新 source 可以直接进入 Flink

## 1. 基本信息

- 表名：`<table_name>`
- 上游名称：`<upstream_name>`
- 拟接入 source：`<source_name>`
- 目标 region：`<region>`
- 使用场景：`routine / non-routine / hot-fix / 待确认`
- 数据规模：`<count(*)>`

## 2. 表结构分析

说明：

- 贴 `DESCRIBE` 结果
- 标出实际可用的唯一标识、地址、坐标、时间字段
- 不要先入为主假设字段一定叫 `id/address/latitude/longitude`

| 字段名 | 类型 | 注释 | 候选用途 |
|--------|------|------|----------|
| `<col_1>` | `<type>` | `<comment>` | `<unique_id/address/lat/lon/other>` |
| `<col_2>` | `<type>` | `<comment>` | `<...>` |

## 3. 样例数据分析

- 样例行数：`10`
- 唯一标识候选：`<field_name>`，重复率：`<value>`
- 地址字段候选：`<field_name>`，非空率：`<value>`
- 坐标字段候选：`<lat_field>/<lon_field>`，非空率：`<value>`
- 时间字段候选：`<field_name>`
- 其他关键字段：`<field_name>`

## 4. 字段质量检查

| 检查项 | 结果 | 评估 |
|--------|------|------|
| 数据总量 | `<value>` | `<合理/过大/过小>` |
| 唯一标识重复率 | `<value>` | `<合格/需处理>` |
| 唯一标识空值率 | `<value>` | `<合格/需处理>` |
| 坐标非空率 | `<value>` | `<合格/需处理>` |
| 地址非空率 | `<value>` | `<合格/需处理>` |
| 时间字段可用性 | `<value>` | `<合格/需处理>` |

## 5. 接入标准判断

根据 `onboarding-spec.md` 和 `field-contracts.md`：

- [ ] 是否有稳定唯一 ID
- [ ] 是否有地址信息字段
- [ ] 是否有坐标信息字段
- [ ] 是否能明确 region
- [ ] 是否满足现有 source contract
- [ ] 是否已在 Java 中注册 source
- [ ] 是否需要 preprocess 才能拼出合法 `content_str`

## 6. source / Java 路由确认

- `AccessUtil.java`：`<已注册 / 未注册 / 待确认>`
- `Core.java`：`<已路由 / 未路由 / 待确认>`
- schema：`<现有 schema / 需新增 schema / 待确认>`

说明：

- 若未注册，Kafka 消息可能被 Flink 丢弃
- 若 source 与上游名字不同，要明确“上游名 -> Kafka source 名”的映射

## 7. 接入路径建议

### 候选路径

1. **跳过 preprocess**
   条件：字段已经满足现有 schema 和 Kafka 契约
2. **需要 preprocess**
   条件：需要字段映射、标准化、拼接 `content_str`、生成 `unique_id`
3. **hot-fix**
   条件：数据本质是修复或更新现有 POI
4. **正式 routine**
   条件：长期稳定供数，需要纳入正式日常链路

### 当前判断

- 建议路径：`<one_of_above>`
- 原因：`<why>`
- 风险：`<risk>`

## 8. 缺失信息

- `<missing_info_1>`
- `<missing_info_2>`

## 9. 建议改动

- 代码：`<files_to_change>`
- 文档：`<docs_to_change>`
- 是否需要更新 catalog：`<yes/no>`
- 是否需要补样例：`<yes/no>`

## 10. 后续步骤

1. 补齐缺失信息
2. 确认 source 与 Java 路由
3. 确认最终接入路径
4. 再决定是否需要新建 preprocess / producer 改动
