# Standardization Playbooks

## Purpose

把 `standardization` 里最常见的任务沉淀成可复用 playbook，方便：

- 人按固定顺序排查
- Codex / Hermes 直接照步骤执行
- 后续新增文档时复用统一结构

这页不是高层介绍，而是“拿到问题后先做什么、再做什么、最后输出什么”的任务手册。

## How To Use

先判断任务属于哪类，再跳到对应 playbook：

1. 路由解释
2. trace 分析
3. 字段血缘 / schema 映射
4. `fmt / pfmt` 排查
5. 国家差异分析
6. 文档维护
7. 代码改动前分析

## Playbook 1: Route Explanation

适用问题：

- 这条数据为什么走这条链路
- 某个 `region / source / messageType` 会不会经过某个 operator

### Required inputs

- `region`
- `source`
- `messageType`
- `priority`

### Read order

1. `README.md`
2. `flow-diagram.md`
3. `processing-matrix.md`
4. 对应 `country-*.md`
5. `flink-pipeline.md`
6. 目标代码

### Steps

1. 先确认是不是 `normal / hot-fix / operation / risk`
2. 找到对应国家主链路
3. 标出是否经过：
   - `RgcProcess`
   - `NerProcess*`
   - `StandarlizeComponents*`
   - `FillPPSchema*`
   - `VectorGen`
   - `DealMessageTypeAndSave`
4. 再单独检查 source 特例：
   - `stvw`
   - `PoiPlatform`
   - `google_crawler`
   - `official zipcode`
   - `stat / std_extent`
5. 最后给出“进入链路的条件”和“绕开链路的条件”

### Required output

- 实际 operator path
- 关键分支条件
- 对应代码文件
- 可能的例外

## Playbook 2: Trace Analysis

适用问题：

- 为什么被 `FILTER DATA`
- 为什么没继续下游
- 为什么结果和预期不一致
- 为什么 risk / hot-fix 输出不同

### Required inputs

- trace 链接或 trace 片段
- `region`
- `source`
- `messageType`
- `error_code_set`

### Read order

1. `troubleshooting.md`
2. `common-operators.md`
3. `country-*.md`
4. `source-to-ppschema-mapping.md`
5. 目标代码

### Steps

1. 确认 trace 对应哪条主链路
2. 找出最后一个正常事件和第一个异常事件
3. 判断异常发生在：
   - `GetODSContent`
   - `RgcProcess`
   - `NerProcess`
   - `StandarlizeComponents`
   - `FillPPSchema`
   - `DealMessageTypeAndSave`
4. 检查是否有：
   - `extra_info` 标记
   - 特定 `error_code`
   - 特定 fmt/pfmt 重算事件
5. 判断问题属于：
   - 输入质量
   - 路由问题
   - 字段映射问题
   - mapping table / config 问题
   - 后置改写问题

### Required output

- 实际链路
- 最关键事件
- 可观测证据
- 最可能根因
- 下一步最值得看的代码/字段

## Playbook 3: Field Lineage

适用问题：

- 某个 `PPSchema` 字段从哪里来
- 为什么这个字段最后是这个值
- 哪一步覆盖了这个字段

### Required inputs

- 目标字段
- `region`
- `source`
- 如果有的话，附 `messageType`

### Read order

1. `ppschema-agent-guide.md`
2. `ppschema-structure.md`
3. `source-to-ppschema-mapping.md`
4. 对应国家 `GetODSContent*` / `FillPPSchema*`

### Steps

1. 先确认字段属于：
   - fixed schema
   - `extra_info`
   - `debug_info`
2. 找原始字段名
3. 找中间 canonical key
4. 找 `FillPPSchema` 落点
5. 再找是否有二次改写：
   - zipcode std
   - mapping table
   - `id_llm_fmt_table`
   - `use_address_as_fmt`
   - source 特例复用

### Required output

- 原始字段名
- 中间 key
- 最终字段路径
- 二次改写点
- 可观测证据

## Playbook 4: Fmt Pfmt Investigation

适用问题：

- 为什么 `fmt` / `pfmt` 长这样
- 为什么某个国家 `fmt` 风格不一样
- 为什么 `fmt/pfmt` 被重算

### Required inputs

- `region`
- `source`
- 如果有的话，附 trace / 样例 PP

### Read order

1. `fmt-pfmt-rules.md`
2. `country-*.md`
3. `GenerateFmt.java`
4. 对应 `FillPPSchema*`

### Steps

1. 先看该国初始拼接规则
2. 再看 source 是否会少填某些组件
3. 检查是否命中这些重写点：
   - `use_address_as_fmt`
   - admin 修正
   - zipcode 标准化
   - mapping table
   - describe / poi filter / LLM fmt
4. 给出“初始 fmt/pfmt”和“最终 fmt/pfmt”的差异来源

### Required output

- 初始拼接规则
- 实际输入组件
- 重写触发点
- 最终变化原因

## Playbook 5: Country Comparison

适用问题：

- 不同国家为什么实现不一样
- 新 source 在某国为什么难接
- 哪个国家最容易有特殊分支

### Read order

1. `processing-matrix.md`
2. `country-*.md`
3. `source-to-ppschema-mapping.md`
4. `fmt-pfmt-rules.md`

### Steps

1. 对比 operator 路径
2. 对比 source 覆盖
3. 对比字段映射
4. 对比 `fmt/pfmt`
5. 对比后置改写点

### Required output

- 相同点
- 差异点
- 差异原因
- 对新 source / 新逻辑的影响

## Playbook 6: Documentation Upkeep

适用问题：

- 补标准化文档
- 统一文档风格
- 补 agent / skill 知识入口

### Read order

1. `documentation-standard.md`
2. `README.md`
3. 目标专项页
4. 对应代码

### Steps

1. 先判断文档缺的是：
   - route
   - field
   - fmt/pfmt
   - trace/debug
   - agent usage
2. 先补事实，再补总结
3. 默认写到字段级、分支级、重写点级
4. 为新页补 README 入口
5. 如果影响 agent 使用，再同步 skill/reference

### Required output

- 新增或更新了哪些知识点
- 对应代码锚点
- 哪些细节是新增沉淀

## Playbook 7: Code Change Preparation

适用问题：

- 准备改标准化代码前先分析

### Steps

1. 先写清改动目标行为
2. 画出当前 route
3. 列出受影响字段
4. 列出受影响国家 / source / messageType
5. 列出可能被动影响的：
   - `fmt/pfmt`
   - zipcode
   - `extra_info`
   - HBase side effects
   - 下游 `control/aggregate`

### Required output

- file targets
- impact scope
- validation plan
- regression risks

## Prompt Templates

### Route

```text
请按 standardization 文档和代码解释这条数据的标准化路由，默认写详细，不要只给高层摘要。

region=TH
source=google_crawler
messageType=update
priority=high
```

### Trace

```text
请按 standardization 文档和代码分析这批 trace，默认写详细，指出关键事件、字段和重写点。

region=PH
source=spx_driver
messageType=update_aggregate
trace=...
```

### Field lineage

```text
请按 standardization 文档和代码解释这个字段的完整血缘，默认写到字段级和重写点级。

region=ID
source=user
field=admin_info.zipcode
```

### Fmt pfmt

```text
请按 standardization 文档和代码分析这个国家的 fmt/pfmt 规则，默认写清初始拼接和后续改写。

region=VN
source=google_crawler
```
