# Standardization Agent Usage

## Purpose

说明如何让 Codex / Hermes 基于当前仓库的 `standardization` 文档和代码处理以下任务：

- 解释标准化链路
- 定位某条数据走了哪条标准化路径
- 判断某个 `region / source / messageType` 会经过哪些算子
- 分析标准化 trace / error code / output 差异
- 修改标准化逻辑或补文档

这份文档同时面向：

- 人：知道怎样把标准化问题描述清楚
- Agent：知道应该先读什么、按什么边界行动、输出什么结论

## Knowledge Layout

当前知识建议分三层读取：

| Layer | File | Purpose |
| --- | --- | --- |
| 项目级行为边界 | `AGENTS.md` | 通用协作方式、编辑边界、安全规则 |
| 模块级 agent 入口 | `docs/modules/standardization/agent-usage.md` | 标准化任务的阅读顺序、提问模板、输出要求 |
| 业务知识库 | `docs/modules/standardization/*` + `src/main/java/com/shopee/map/standardization/*` | 具体链路、国家差异、配置、hot-fix/risk/operator 行为 |

原则：

- 模块知识放在 `docs/modules/standardization`，不要塞进全局规则
- Agent 先读模块入口，再读目标专项页和代码
- 如果文档与代码冲突，先指出冲突，以代码现状为准
- 标准化文档默认应尽可能详细、具体到细节；除非用户明确要求简版，否则不要只写高层摘要

## Recommended Reading Order

处理标准化问题时，推荐按这个顺序读：

1. `docs/modules/standardization/README.md`
2. `docs/modules/standardization/overview.md`
3. `docs/modules/standardization/flink-pipeline.md`
4. `docs/modules/standardization/flow-diagram.md`
5. `docs/modules/standardization/processing-matrix.md`
6. `docs/modules/standardization/playbooks.md`
7. `docs/modules/standardization/agent-prompt-recipes.md`
8. `docs/modules/standardization/input-output.md`
9. `docs/modules/standardization/documentation-standard.md`
10. `docs/modules/standardization/ppschema-agent-guide.md`
11. `docs/modules/standardization/config.md`
12. `docs/modules/standardization/common-operators.md`
13. 按任务类型再选读：
   - `hot-fix.md`
   - `operation.md`
   - `risk.md`
   - `country-*.md`
   - `troubleshooting.md`
14. 最后回到目标代码文件

## Task Types

标准化任务大致分四类：

### 1. Explain / trace route

目标：

- 解释一条数据为什么走某条链路
- 判断某个 region/source/messageType 会不会经过某个算子

优先读：

- `playbooks.md`
- `agent-prompt-recipes.md`
- `flow-diagram.md`
- `processing-matrix.md`
- 相关 `country-*.md`
- `StandardizationFlinkMainTH.java`

### 2. Bug / regression analysis

目标：

- 为什么被 `FILTER DATA`
- 为什么没进 aggregate
- 为什么 risk 输出不同
- 为什么 `stvw` / `PoiPlatform` 行为异常

优先读：

- `playbooks.md`
- `troubleshooting.md`
- `hot-fix.md` / `risk.md`
- `common-operators.md`
- 对应国家代码

### 3. Code change

目标：

- 修改某国家标准化逻辑
- 新增/修正 source 特例
- 调整 output、messageType、HBase side effect

优先读：

- `playbooks.md`
- `maintenance.md`
- 目标国家文档
- 目标代码 + `DealMessageTypeAndSave` / `HotFix` / `Operation`

### 4. Documentation upkeep

目标：

- 补标准化文档
- 同步代码与文档口径
- 做 agent/skill 知识入口

优先读：

- `README.md`
- `documentation-standard.md`
- `playbooks.md`
- `agent-prompt-recipes.md`
- `processing-matrix.md`
- 相关专项页

### 5. Schema / field-shape questions

目标：

- 查 `PPSchema` 某个字段在哪里
- 看 `pp_schema / pp` 的嵌套 shape
- 区分固定字段和 `extra_info` 动态 key
- 判断 `FillPPSchema*` 最终会产出什么结构

优先读：

- `playbooks.md`
- `ppschema-agent-guide.md`
- `ppschema-cheatsheet.md`
- `ppschema-structure.md`
- `ppschema-examples.md`

## Minimum Inputs By Task

### For route / explanation questions

至少提供：

- `region`
- `source`
- `messageType`
- `priority`
- 目标问题

### For trace analysis

至少提供：

- trace 链接 / trace 片段
- `region`
- `source`
- `messageType`
- `error_code_set`
- 你关注的问题

### For schema / field questions

至少提供：

- 目标字段名或 JSON 片段
- `region`
- `source`
- 如果有的话，附上 `messageType`
- 你想确认的是字段路径、字段含义，还是产出 shape

### For code change requests

至少提供：

- 目标国家或公共算子
- 期望行为
- 当前异常行为
- 是否允许改代码还是只做分析

如果这些信息缺失，Agent 应该先补上下文，不应直接猜。

## Prompt Templates

### Template: Explain Route First

```text
请按 docs/modules/standardization 的文档和代码解释这条数据会怎么走，不要先改代码。

region=ID
source=stvw
messageType=hot_fix_update
priority=low

我想知道：
1. 会不会经过 RgcProcess
2. 会不会走普通国家流水线还是 HotFix
3. 最终会不会走 DealMessageTypeAndSave
4. 哪几个代码文件最关键
```

### Template: Trace Analysis

```text
请按 docs/modules/standardization 的文档和代码分析这批标准化 trace，只做分析，不要改代码。

trace/链接=...
region=SG
source=google_crawler
关注问题=为什么被 FILTER DATA / 为什么没继续下游

请输出：
1. 这批数据实际走的链路
2. 关键算子和关键字段
3. 主要异常点
4. 是代码逻辑、数据质量还是依赖问题
5. 下一步最值得看的文件或 trace 字段
```

### Template: Implement After Analysis

```text
按刚才分析结论修改 standardization 代码。

要求：
- 先说明准备修改哪些文件
- 改动只限 standardization 相关代码和文档
- 不要执行生产动作
- 完成后说明这次改动影响到哪条链路、哪些 region/source/messageType
```

### Template: Schema First

```text
请按 docs/modules/standardization 的 PPSchema 文档和代码解释这个字段，不要先改代码。

region=ID
source=stvw
messageType=hot_fix_update
字段/片段=pp_schema.address_info.formatted_address

请输出：
1. 这个字段在 PPSchema 里的标准路径
2. 它属于固定 schema 字段还是 extra_info 动态 key
3. 哪些算子最可能读写它
4. 如果 trace 里看不到，下一步该查哪层结构
```

## Expected Agent Output

做标准化分析或方案时，Agent 输出应包含：

1. **Route**
   这条数据或这类数据实际经过哪些算子
2. **Evidence**
   对应文档页和关键代码文件
3. **Branching**
   为什么走 normal / hot-fix / operation / risk 其中之一
4. **Special Cases**
   是否命中 `stvw / PoiPlatform / stat / google_crawler / official zipcode` 等特例
5. **Risk**
   逻辑风险、数据风险、HBase side effect、下游影响
6. **Edit Plan**
   如果要改代码，准备改哪些文件
7. **Validation**
   怎么验证改动是否真的命中目标链路

如果任务是 schema / field 问题，再额外包含：

8. **Field Path**
   标准路径和嵌套层级
9. **Shape Notes**
   是 map、list、set 还是普通字符串字段

如果任务是文档维护，再额外满足：

10. **Code Anchors**
    对应到具体类、函数、配置或 mapping table
11. **Rewrite Points**
    写清哪些字段或结果会被二次改写
12. **Observable Evidence**
    写清 trace event、error code、`extra_info` key 或输出字段

## Execution Boundaries

标准化相关任务里，Agent 不应擅自执行：

- 生产 Kafka 写入
- 生产 HBase 改写
- 生产作业启动或重启
- 任何需要真实环境副作用的标准化回放

除非用户明确授权具体动作。

## Skill Entry

如果本机已安装 skill，也可以显式预加载：

```bash
cd /Users/wei.hehw/cursor/pipeline-stream
hermes chat -s pipeline-stream-standardization --checkpoints
```

Codex 侧可用：

- `$pipeline-stream-standardization`

作为标准化任务的专用入口。
