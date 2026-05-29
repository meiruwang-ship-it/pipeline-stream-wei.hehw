# Standardization Agent Prompt Recipes

## Purpose

给 Codex / Hermes 和人工协作都提供一组稳定 prompt 模板。

这些模板的目标不是“漂亮”，而是：

- 能稳定把任务描述到标准化代码能回答的粒度
- 默认引导 agent 输出详细、具体、可验证的结果

## Route Analysis

```text
请按 docs/modules/standardization 的文档和代码解释这条数据会怎么走，默认写详细，不要只给高层摘要。

region=ID
source=stvw
messageType=hot_fix_update
priority=low

请输出：
1. 实际 operator path
2. 关键分支条件
3. 特例 source 是否命中
4. 关键代码文件
5. 哪些字段最关键
```

## Trace Debug

```text
请按 docs/modules/standardization 的文档和代码分析这批标准化 trace，默认写详细，不要改代码。

region=SG
source=google_crawler
messageType=update
trace=...

请输出：
1. 实际链路
2. 最后一个正常事件和第一个异常事件
3. 关键字段和关键 extra_info
4. 是否发生 fmt/pfmt、zipcode 或 admin 重写
5. 最可能根因
6. 下一步最值得看的代码
```

## Field Lineage

```text
请按 docs/modules/standardization 的文档和代码解释这个字段的完整血缘，默认写到字段级和重写点级。

region=VN
source=user
messageType=update
field=location_info.center.lat

请输出：
1. 原始字段
2. GetODSContent 中间 key
3. FillPPSchema 落点
4. 是否会被二次覆盖
5. 哪些 trace / extra_info 可以证明
```

## Fmt Pfmt

```text
请按 docs/modules/standardization 的文档和代码分析 fmt/pfmt 规则，默认写详细。

region=PH
source=spx_driver

请输出：
1. 初始 fmt/pfmt 拼接顺序
2. fmt 比 pfmt 多哪些内容
3. 分隔符风格
4. 哪些逻辑会重写 fmt/pfmt
5. 一个典型字段血缘样例
```

## Documentation Upkeep

```text
请按 docs/modules/standardization/documentation-standard.md 的要求补标准化文档，默认写详细，不要只补总结。

目标主题=...

请输出：
1. 准备新增/修改哪些文档
2. 每份文档准备补哪些细节
3. 对应代码锚点
4. 是否需要同步 skill / agent 入口
```
