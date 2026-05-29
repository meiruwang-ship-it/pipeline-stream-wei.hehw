---
title: Pipeline 3.0-全量表合并操作手册
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline 3.0-全量表合并操作手册
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-full-table-merge.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline 3.0-全量表合并操作手册

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 目前，例行增量每天会自动合并至全量表最新分区，抓取源之后将由 @xinpeng.zhang 合并
- 全量表：map_poi.map_pipeline_after_preprocess_df
- 字段	类型	说明
- unique_id	string	唯一键，不同数据源content_str中确定唯一性的id字段不同，合并时请将id字段放置到此字段
- content_str	string	入库数据json
- latitude	string	不同数据源content_str对应字段名不同，合并时请注意
- longitude	string	不同数据源content_str对应字段名不同，合并时请注意
- admin1	string	不同数据源content_str对应字段名不同，合并时请注意
- admin2	string	不同数据源content_str对应字段名不同，合并时请注意
- admin3	string	不同数据源content_str对应字段名不同，合并时请注意
- admin4	string	不同数据源content_str对应字段名不同，合并时请注意
- raw_address	string	不同数据源content_str对应字段名不同，合并时请注意
- region	string
- grass_date	string
- source	string
- 例行增量合并任务：
- https://datasuite.shopee.io/scheduler/workflow/map_poi_9094788/matrix
- 抓取源合并步骤：
- 1.确定全量表最新分区
- 1
- hdfs dfs -ls hdfs://R2/projects/map_poi/hive/map_poi/map_pipeline_after_preprocess_df/region={对应地区}
- 如上，最新分区就是2026-03-02，那么新入的抓取数据合并至当前日期分区即可
- 2.合并逻辑
- 展开源码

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

- `raw/confluence/map-team/pipeline3-full-table-merge.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=3113039319
