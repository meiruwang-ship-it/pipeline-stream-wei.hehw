---
title: Pipeline3.0-TopN query ac中间结果获取操作
status: source-captured
confidence: medium
page_type: query-guide
source_page_title: Pipeline3.0-TopN query ac中间结果获取操作
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-topn-query-ac.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0-TopN query ac中间结果获取操作

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 相关说明：
- 1) 检索提供的操作流程：02.获取ac中间结果
- 2) 处理任务：https://datasuite.shopee.io/scheduler/dev/task/manual/map_poi.studio_6617147/matrix?project_code=map_poi
- 3) 结果输出表设计：
- 字段名	字段类型
- session_token	string
- user_lat	double
- user_lng	double
- input	string
- radius	string
- retrieve_result	array<map<string, string>>
- post_process_data	array<map<string, string>>
- region	string
- grass_date	string
- use_case	string
- 2）建表语句
- 展开源码
- 操作步骤：
- 找到上述对应的处理任务
- 修改任务参数
- --topN	数字，指定想要获取的topN
- --region	指定region
- --start_date	指定日志获取的开始日期
- --end_date	指定日志获取的开始日期
- --use_case	指定场景：
- 首页：shopeefood.delivery_address_ac
- 地址新增页：shopeefood.select_address_ac
- 执行任务
- 从目标表中获取topN结果数据
- 目标表：map_poi.app_pipeline_top_query_ac_result_df
- 查询语句 展开源码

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

- `raw/confluence/map-team/pipeline3-topn-query-ac.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2355770165
