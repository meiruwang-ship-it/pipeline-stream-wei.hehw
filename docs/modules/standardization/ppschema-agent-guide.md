# PPSchema Agent Guide

## Purpose

给 Codex / Hermes 这类 agent 一个稳定的 `PPSchema` 阅读入口，避免每次遇到 schema 问题都从代码树里重新摸索。

这页不重复展开字段细节，而是回答三个问题：

1. 什么时候需要看 `PPSchema`
2. 先看哪一页最省时间
3. 做分析或改代码时，最容易漏掉什么

## When To Use

出现这些任务时，优先进入这组文档：

- 用户问“这个字段在 `pp_schema` 里哪里”
- trace 里已经看到 `pp / pp_schema / PPSchema`，但不知道字段含义
- 需要判断某个 source 是自己组装 PP，还是复用上游 PP
- 需要比较新旧 PP 是否真的变了
- 要改 `FillPPSchema*`、`HotFix`、`TransformPPSchema`、`DealMessageTypeAndSave`

## Read Path

按任务类型走，不需要每次全读。

### 1. 快速查字段路径

先看：

- [ppschema-cheatsheet.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-cheatsheet.md)

适合：

- Kibana trace 排查
- 查 JSON path
- 看 `formatted_address / raw_address / zipcode / trace_id`

### 2. 理解完整结构

先看：

- [ppschema-structure.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-structure.md)

适合：

- 要确认字段树
- 要看继承关系
- 要弄清楚 `extra_info / address_component / debug_info`

### 3. 对照实际 shape

先看：

- [ppschema-examples.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-examples.md)

适合：

- 不确定输入/输出 JSON 长什么样
- 想区分普通 PP、`stvw` 风格 PP、extra-info-heavy PP

## Most Common Questions

### `pp_schema` 和 `pp` 是什么关系

- 某些 ODS schema 会把嵌套 PP 放在 `pp_schema`
- 也有代码通过 `alternate = "pp"` 同时兼容 `pp`
- 做 trace 分析时，不要只搜一种字段名

### `PPSchema` 自己定义了多少字段

- 大部分字段在 `InfoSchema`
- `PPSchema` 自己新增的核心字段主要是 `pp_id`

### 为什么很多逻辑都在 `extra_info`

- 因为标准化里很多 source 特例不想改主结构
- 所以会把 `filtered`、`polygon`、`stvw_index_id`、zipcode 修正标记等塞进 `extra_info`

### 怎么判断两个 PP 是否“关键字段相同”

- 先看 [ppschema-structure.md](/Users/wei.hehw/cursor/pipeline-stream/docs/modules/standardization/ppschema-structure.md) 里的 `importantColumnEquals`
- 不要自己凭直觉只比 `formatted_address`

## Code Anchors

如果文档不够，优先回这些代码：

- `src/main/java/com/shopee/map/schema/PPSchema.java`
- `src/main/java/com/shopee/map/schema/InfoSchema.java`
- `src/main/java/com/shopee/map/schema/Region.java`
- `src/main/java/com/shopee/map/schema/ODSStvwSchema.java`
- 各国 `FillPPSchema*`

## Output Expectations For Agents

当 agent 回答 `PPSchema` 相关问题时，最好显式包含：

1. 目标字段路径
2. 它属于哪一层
3. 是否是固定 schema 字段，还是 `extra_info` 动态 key
4. 这个字段通常在哪些算子被读/写
5. 如果做 trace 排查，应该在输入、PP 中间态还是输出消息里看它

## Typical Mistakes

- 把 `PPSchema` 当成平铺 JSON，忽略 `InfoSchema` 继承层
- 只看 `formatted_address`，不看 `partial_formatted_address / raw_address / address_component`
- 忽略 `debug_info.message_type`，导致 route 判断错位
- 把 `extra_info` 里的业务标记误当成固定字段
- 分析 `stvw` 时忘了它可能复用上游 `pp_schema`
