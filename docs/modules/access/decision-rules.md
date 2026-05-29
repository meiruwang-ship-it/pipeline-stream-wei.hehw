# Access Decision Rules

## Purpose
提供新增或修改 `access` 上游接入时的判断规则，方便人和 Agent 选择正确路径。

## Scope
覆盖：
- 什么时候需要 preprocess
- 什么时候需要 routine producer
- 什么时候只用 non-routine
- 新增脚本时优先参考哪个模板

## Rule 0: 提供原始 Hive 表时先做 Data Suite 可接入分析

如果用户的接入请求已经给出原始 Hive 表名，例如 `dev_map_poi.xxx`：

1. 在 Codex 桌面/应用会话中，必须先尝试 Chrome Codex 插件控制用户当前已登录 Chrome 进入 Data Suite；不要因为 `.agent_handoff/requests/approved/` 里存在旧 request 就跳过插件尝试。
2. 只执行 read-only SQL：`DESCRIBE <table>`、必要的表结构/分区查询和 `SELECT ... LIMIT 10`。
3. 不使用 Chrome DevTools MCP 或 Codex 内置浏览器操作 Data Suite。
4. 只有在 Chrome Codex 插件连接失败、用户要求异步交接、或当前不是 Codex 可控浏览器环境时，才创建并校验 Data Suite handoff request，或让用户提供同一组只读 SQL 结果。
5. 基于实际表结构和样例数据检查唯一标识、地址/名称、经纬度、region、grass_date/source 或可映射字段。
6. 在最终方案中写明 Data Suite 执行证据；没有执行结果时，只能输出阻塞说明或待补信息，不能直接给最终接入方案。

这条规则优先于后续 preprocess、producer、source 注册判断。

## Rule 1: 是否需要 preprocess
满足以下任一情况，通常需要新增或修改 preprocess：
- 原始数据不是 `access` Kafka 可直接消费的统一结构
- 需要做字段清洗、唯一键生成、地址拼接、经纬度补齐
- 需要与历史数据做 diff
- 需要先落 HDFS 中间层再交给例行 producer

如果数据已经是中间层标准结构，且只做一次性投递，可跳过 preprocess。

## Rule 2: 是否需要 routine producer
满足以下条件，优先补 routine producer：
- 这是正式长期接入
- 需要按天或按固定频率例行发送
- 后续会被 workflow / scheduler 使用

否则，如果只是一次性修复、专题补投、局部重放，优先使用 non-routine producer。

## Rule 3: 是否只用 non-routine
下列场景通常只需要 non-routine：
- 某个历史日期的补数
- 某个专题 source 的小范围重投
- 先验证结构，不确定是否会长期接入
- 当前国家尚未进入正式例行链路

## Rule 4: 选择哪个 preprocess 模板
优先按 `source` 类型选，再按国家相似性选：

- `user` -> 先参考同区域的 `*_user_preprocess_insert.py`
- `google` -> 先参考 `*_google_preprocess_insert.py`
- `spx_driver` -> 先参考 `*_spx_preprocess_insert.py`
- `foody` -> 先参考 `*_foody_preprocess_insert.py`

如果目标国家还没有该 source：
1. 先选同 source 的其他国家脚本
2. 再选地址结构最相近的国家脚本

## Rule 5: 选择哪个 producer 模板
- 正式长期接入 -> 先参考 `routine/<region>_routine_send_access_kafka.py`
- 一次性修复 -> 先参考 `non_routine/<region>_send_access_kafka.py`

如果目标国家没有现成脚本：
1. 优先选参数模式已经成熟的 routine 脚本，例如 `th_routine_send_access_kafka.py`
2. 非例行则选最接近的数据读取方式脚本

## Rule 6: 什么时候必须更新 coverage matrix
下列情况必须更新：
- 新增 preprocess 脚本
- 新增 routine producer
- 新增 non-routine producer
- 某个国家新增 source 覆盖
- 某个国家从 only non-routine 变成支持 routine

## Rule 7: 什么时候必须更新 manifest
只要以下任一发生，就要更新 `access-manifest.yaml`：
- 新增文件路径
- 删除旧脚本
- source 命名变化
- region 支持状态变化

## Rule 8: 什么时候要停下来人工确认
以下情况不建议让 Agent 直接拍板：
- 原始数据字段语义不清楚
- `source` 命名与历史不一致
- 原始表名、业务代号、需求口径像新 source，但 Java `AccessUtil` / `Core` 未注册
- 需要决定是否进正式 routine
- 需要决定是否与现有脚本合并还是新建脚本
- 涉及下游结构变更或 `content_str` 大改

## Rule 9: Preprocess vs Direct Hive 投递

发数预处理的决策规则：

| 场景 | 方式 |
|---|---|
| content_str 只需 `to_json(struct(all_columns))` | 追加 SQL 段到 `id_send_access_kafka.py`，跳过 preprocess |
| 需要字段重组、嵌套拼装、复杂转换 | 建独立 preprocess 脚本 |
| 需要生成唯一键(unique_id) | 建独立 preprocess 脚本 |
| 需要 buyer/seller 拆行 | 建独立 preprocess 脚本（参考 `id_foody_preprocess_insert.py` 的 split_address） |
| 需要与历史数据 diff 去重 | 建独立 preprocess 脚本 |

判断依据：原始字段名是否与 Flink Schema 字段名直接对齐。对齐则 to_json 即可，不对齐则需要映射。

**核心原则**：非例行接入如果需要生成唯一键等操作也需要preprocess，除非只是需要将所有字段封装到content_str就无需preprocess。

## Rule 10: 非例行接入约束

非例行接入的改动范围约束：

- 只改 `*_send_access_kafka.py`（追加 SQL 段或注释/激活）
- **不改** `*_routine_send_access_kafka.py`（例行脚本）
- **不改** `*_merge_full_table.py`（除非用户明确要求做全量表合并）
- 预处理需要字段重组、生成唯一键(unique_id)等操作时建独立脚本，不需要时直接读 Hive

## Rule 11: 方案设计必须首先判断 Preprocess 需求

**强制规则**：任何接入方案设计时，必须首先判断是否必须有preprocess，并明确说明理由。

### 判断流程

```
原始数据分析
    ↓
是否需要以下任一操作？
    ├─ 生成 unique_id（原始数据无唯一标识）
    ├─ 字段映射/重组（字段名与Flink Schema不一致）
    ├─ buyer/seller 拆行（单行数据需拆成多行）
    ├─ 历史数据去重（需与已有数据diff）
    ├─ 嵌套结构拼装（如平铺字段→PPSchema）
    └─ 数据清洗/过滤（需满足特定质量要求）
    ↓
是 → 必须建 preprocess 脚本
否 → 可跳过 preprocess，直接 to_json(struct(all_columns))
```

### 方案设计模板

设计方案时必须包含此判断项：

```
## Preprocess 判断

- [ ] 是否需要生成 unique_id？ → 原因：
- [ ] 是否需要字段映射？ → 原因：
- [ ] 是否需要buyer/seller拆行？ → 原因：
- [ ] 是否需要历史去重？ → 原因：
- [ ] 是否需要嵌套结构？ → 原因：

结论：[需要/不需要] preprocess
理由：[具体说明]
```

## Rule 12: 原始表名不等于 Kafka source

当需求里出现类似 `usernew`、`xxx_new`、`test_access_xxx` 这样的名字时，先判断它是：

- 新的业务 source，需要 Java 注册和独立路由
- 现有 source 的新原始表/子来源，只需要 preprocess 映射
- 临时测试表，只适合作为一次性输入

判断顺序：

1. 查 `AccessUtil.java` 是否已有同名 source。
2. 查 `Core.java` 是否已有对应 `source + region` 路由。
3. 查 `source-contracts.md` 是否已有契约。
4. 如果没有注册，默认不要把该名字写入 Kafka 外层 `source`。

常见推荐做法：

| 场景 | 推荐 |
| --- | --- |
| 表名叫 `usernew`，字段语义仍是 user 地址 | 复用 `source=user`，在 `content_str.data_type` 或辅助字段里标识 `usernew` |
| 下游需要独立统计/路由 `usernew` | 新增 Java source、schema 或复用 schema 分支 |
| 只是测试表 | 不新增 source，先做 Data Suite 只读分析 |

原因：Kafka 外层 `source` 是 Java access 路由键，不是原始表别名。写成未注册 source 会导致数据无法进入正确处理分支。

## Rule 13: 缺少经纬度时不能直接判定可接入

如果原始表只有地址和行政区划，没有 `latitude` / `longitude` 或可可靠 join 出坐标的 key，不能给出“可直接接入”的结论。

推荐结论：

- 可以作为接入候选原始表
- 必须先通过 preprocess 补齐坐标或确认无坐标接入策略
- 未补坐标前不建议发 Kafka 进入完整 pipeline

例外情况需要人工确认：

- 该 source 的下游明确只做地址文本处理
- 业务接受无坐标数据进入低质量链路
- 有独立的后置 geocoding / address_std 流程负责补坐标

## Recommended Agent Workflow
1. 先读 `access-manifest.yaml`
2. 再看 `coverage-matrix.md`
3. 判断是正式接入还是专题补投
4. 选最接近模板脚本
5. 根据 `onboarding-spec.md` 校验最小契约
6. 完成后回写 manifest 和文档

## Related Docs
- [onboarding-spec.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/onboarding-spec.md)
- [coverage-matrix.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/access/coverage-matrix.md)
