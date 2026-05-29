# Standardization Documentation Standard

## Purpose

定义 `standardization` 文档的默认粒度和写法。

这份标准的核心要求只有一句话：

**标准化文档默认必须尽可能详细、具体到细节，不要满足于高层概述。**

只要用户没有明确要求“简版”或“只看结论”，标准化相关文档都应优先写成能落到代码、字段、分支、特殊值和二次改写点的版本。

## Default Depth Requirement

标准化文档默认不应只回答：

- “这条链路大概怎么走”
- “这个国家大致有什么特例”
- “这个字段大概来自哪里”

而应尽量回答到下面这种粒度：

- 具体是哪个类、哪个函数、哪个分支
- 输入字段名是什么
- 中间 key 是什么
- 最终落到 `PPSchema` 的哪个字段
- 中间是否被清洗、补齐、覆盖、跳过、降级、回填、透传
- 哪些 source / region / messageType 会触发这个行为
- 哪些 trace event、error code、`extra_info` key 可以证明这件事

## Required Detail Levels

### 1. Route docs

至少写清：

- 入口类
- region 分流点
- source / messageType 特例分支
- 会经过哪些 operator
- 哪一步会停、跳过、改写

不够详细的写法：

- “TH 会走标准化流水线”

合格写法：

- “`TH` 走 `GetODSContentTH -> RgcProcess -> NerProcessTH -> FillPPSchemaTH -> VectorGen -> DealMessageTypeAndSave`，且当前主链路里没有独立 `StandarlizeComponentsTH`”

### 2. Field docs

至少写清：

- 原始字段名
- `GetODSContent*` 中间 key
- `PPSchema` 落点
- 二次改写点

不够详细的写法：

- “zipcode 会进入 PP”

合格写法：

- “`user.zipcode -> zipcode -> admin_info.zipcode`，在 `ID` 中还会经过 `FillPPSchemaID.updateZipcode`，可能被官方 zipcode 列表或 HBase 结果覆盖，并写 `extra_info.zipcode_std_updated`”

### 3. fmt / pfmt docs

至少写清：

- 初始拼接顺序
- `fmt` 比 `pfmt` 多什么
- 分隔符风格
- 哪些逻辑会重算或覆盖 `fmt/pfmt`

### 4. Trace / debug docs

至少写清：

- 看哪些 trace 字段
- 常见事件名 / error code
- 哪些现象说明进入了哪个分支
- 哪些现象说明结果被二次改写过

## Preferred Evidence Types

标准化文档优先引用这些“硬证据”：

1. 代码类和函数名
2. 具体字段名
3. 中间 key 名
4. `extra_info` key
5. trace event 名
6. error code
7. 配置项 / mapping table 名

尽量少用这种模糊描述：

- “有时”
- “可能会”
- “某些情况”

如果必须这样写，最好紧跟触发条件。

## Preferred Writing Pattern

推荐优先使用这些结构：

### For route pages

- `Purpose`
- `Entry Class`
- `Branching Rules`
- `Operator Path`
- `Special Cases`
- `Validation`

### For field mapping pages

- `Raw Field`
- `Canonical Key`
- `PPSchema Target`
- `Transform / Override`

### For country pages

- `Pipeline`
- `Main Files`
- `Source-specific behavior`
- `fmt/pfmt notes`
- `Rewrite points`
- `Related config`

## Minimum Checklist Before Publishing

标准化文档在提交前，至少自检这几项：

- 是否写到了真实代码文件，而不是只有概念描述
- 是否说明了 source / region / messageType 条件
- 是否说清字段是在输入、中间层，还是最终 PP
- 是否写出二次改写点
- 是否标出关键 `extra_info` / trace / error code
- 是否把“例外”写出来，而不是只写主流程

如果有任一项没有覆盖，通常说明这页还不够细。

## Agent Requirement

Codex / Hermes 在维护或新增标准化文档时，默认应：

- 倾向补细节，而不是压缩成摘要
- 优先增加字段级、分支级、函数级信息
- 在高层概览之外，补至少一层可执行的细节

除非用户明确要求：

- “只要简版”
- “只看一页总结”
- “不要展开细节”
