---
title: Pipeline3.0 - 分拆/合并/下线/打标
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline3.0 - 分拆/合并/下线/打标
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-split-merge-offline-tagging.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0 - 分拆/合并/下线/打标

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 分拆
- pipeline支持将特定零件从特定成品上拆离，期间伴随着关系、母库的变更，按照业务场景诉求，目前支持四种场景下分拆：
- 零件解绑 > 重新自然流+反关系：拆离的零件与当前成品记录反关系，强制不与当前成品聚合在一起；
- 零件解绑 > 重新自然流（不写反关系）：拆离的零件与当前成品不记录反关系，有一定概率与当前成品聚合在一起；
- 零件解绑 > 流入指定簇：拆离的零件与当前成品不记录反关系，且当前零件强制绑定到特定成品
- 零件解绑 > 新增簇：拆离的零件与当前成品不记录反关系，且当前零件强制独立成簇
- 算法侧提供数据规格
- Field
- Type
- Remark
- 备注
- pp_id
- string
- 零件id
- index_id
- 成品id
- fix_type
- int
- 1, 零件解绑，重新自然流+反关系
- 2, 零件解绑，流入指定簇
- 3, 零件解绑，新增簇
- 4, 零件解绑，重新自然流（没有反关系）
- 1-4（分拆场景）：当一个簇下仅有一个pp，当前pp不能从从前簇下拆离；
- split_info
- object
- 若 fix_type 为 1, 则该字段不为空,
- 其为需要拆分的母库数据 index 和 ppid
- index
- 被拆分的 index
- ppid
- 被拆分的 ppid
- split_specified_cluster_info
- 若 fix_type 为 2, 则该字段不为空
- 其为需要拆分的ppid、index，以及待绑定的other_index
- other_index
- 强绑定的index
- split_independent_cluster_info
- 若 fix_type 为 3, 则该字段不为空
- 其为需要拆分的ppid、index
- split_no_reverse_info
- 若 fix_type 为 4, 则该字段不为空
- 详情可见场景说明&提供数据格式
- 数据推送前置条件
- 开启Access、Standard、Control(Fusion)、Aggregate Flink运行任务；
- 发数任务（模板）
- 触发发数任务前需保证接入、标准化、总控(融合)、聚合flink任务均已开启。
- 合并(目前已支持多成品merge，推荐使用此接口)
- pipeline支持特定两个成品间的合并，比如index1合并到index2，index1会删除，其下的所有零件会重新挂接到index2下，并触发index2的重新融合，期间伴随着关系、母库的变更。
- 为空即可
- 成品id	与merge_info中的main_index保持一致
- 0, 合并
- 0(合并场景)：不能出现自己和自己merge的数据；不能出现一个index_id既是main_index，又是other_index的场景，比如a合并到b，b合并到c
- merge_info
- 若 fix_type 为 0, 则该字段不为空,
- 其为需要合并在一块的母库数据的 index
- main_index
- 被合并的母库数据
- 合并的目标
- 需要合并进去的其他 index
- 下线
- pipeline支持将特定无效零件从成品中下线，并触发成品的重新融合，期间伴随着关系、母库的变更。
- 下线与回滚是两个操作，回归相关操作可见：data_mining 数据回滚操作
- source	string	零件源名称
- region	string	国家
- 触发发数任务前需保证总控(融合)flink任务已开启。
- 打标
- Pipeline3.0 - 打标

# 前置条件 / 权限

TODO(人工确认): 请基于 raw 中的任务平台、Hive/HBase/ES/Kibana/DataSuite/运营平台入口逐项确认权限。

# 输入参数

TODO(人工确认): 请基于 raw 中出现的 region、grass_date、version、source、table、index、pp_id、index_id 等字段补全。

# 操作步骤

TODO(人工确认): 本页已保存 raw；执行生产操作前，必须回看 raw/原始 Confluence，确认步骤、环境、参数和影响范围。

# 验证步骤

TODO(人工确认): 从 raw 中提取 Hive/ES/HBase/Kibana/平台状态/任务日志/trace 等验证方式后再执行。

# 风险点

- 本页包含批量采集正文，但截图和 UI-only 细节可能未完整 OCR。
- 涉及生产数据修改、注入、重刷、发布、HBase/Hive/ES 操作时，必须确认 region、环境、版本和回滚方案。
- 不要只凭标题或本页自动抽取要点执行破坏性操作。

# 截图 / OCR notes

详见 raw 文件末尾 `## 截图 / OCR notes`。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-split-merge-offline-tagging.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2307861644
