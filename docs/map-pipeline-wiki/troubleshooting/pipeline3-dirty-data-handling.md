---
title: pipeline-3.0 脏数据处理文档
status: source-captured
confidence: medium
page_type: troubleshooting
source_page_title: pipeline-3.0 脏数据处理文档
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-dirty-data-handling.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline-3.0 脏数据处理文档

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 背景
- 影响范围
- 量级评估
- 处理方案
- 1.分析脏数据情况
- 3.删除脏数据
- 4..检查是否还存在脏数据
- 6.清hbase，重新注入
- 7.确定无误删除备份数据
- 8.全量表清理
- 由于user源上游表ID分区处理有误，导致ID入库的user源数据混杂其他国家数据，虽然在standard层我们会通过rgc过滤掉越界数据，但长此以往PP库就会存在大量的脏数据，hbase注入/每日例行同步等流程耗时过长。因此我们计划将这部分脏数据（坐标越界）清理。
- ods_pp关系库	map_poi.dwd_pipeline_ods2pp_relationship_daily
- pp库	map_poi.app_pipeline_parse_map_poi__pp_layer_d
- ID	2025-07-28	151059643	28100881
- BR	2025-07-25	11380913	2793759
- PH	2025-07-28	18208087	4516083
- 抽取pp库脏数据 展开源码
- 展开源码
- 之前基于的pp库版本已经清理了，只能基于清理前最近的pp库找到对应的ods_id，再去关联最新的全量表分区做清理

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

- `raw/confluence/map-team/pipeline3-dirty-data-handling.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2846468545
