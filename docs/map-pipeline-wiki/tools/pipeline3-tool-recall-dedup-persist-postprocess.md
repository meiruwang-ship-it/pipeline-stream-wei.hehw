---
title: pipeline3.0 - 【工具】召回&判重&落盘&后处理
status: source-captured
confidence: high
page_type: tool-guide
source_page_title: pipeline3.0 - 【工具】召回&判重&落盘&后处理
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-tool-recall-dedup-persist-postprocess.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - 【工具】召回&判重&落盘&后处理

# TL;DR

该工具流程覆盖 ES 特定版本注入、发送数据到 pipeline、解析召回数据并统计指标；关键参数包括 region、grass_date、es_index/es_index_prefix、version。

# 适用场景

- 离线构造 ES index。
- 将自定义 Hive 数据源发送到 pipeline 做召回/判重/落盘。
- 解析召回数据并输出宽表/统计数据。

# 前置条件 / 权限

- DataSuite/Scheduler 任务权限。
- Hive 数据源表准备完成。
- Kibana/ES index 管理访问权限。
- 能修改任务代码中的数据源映射逻辑。

# 输入参数

- --region
- --grass_date
- --es_index_prefix / --es_index
- --es_recall_num
- --version
- Hive 输入表字段：source_id/id/raw_address/admin_division_1~4/zipcode/latitude/longitude/region

# 操作步骤

- 步骤 1：按 region 选择任务，将特定 grass_date 数据注入 ES；index 命名为 es_index_prefix + "_" + grass_date。
- 在 Kibana index management 查看新 index；如需 Kibana 查询，创建 pattern。
- 步骤 2：发送数据到 pipeline，配置 region、grass_date、es_index、es_recall_num。
- 修改任务代码，将 Hive 表字段转成 pipeline 标准字段。
- 提交任务到 dev，检查日志中的 sending version。
- 根据 trace Kibana 检查 pipeline 处理过程。
- 从日志末尾获取落盘统计和 SQL 条件。
- 步骤 3：使用 region/version/grass_date 解析召回数据并统计。

# 验证步骤

- 检查任务执行状态和日志。
- 检查 trace Kibana。
- 宽表查询：dev_map_poi.dwd_aggregate_spx_recall_record_daily 按 grass_date/region/version 过滤。
- 统计表查询：原文在 copy-all 末尾截断，需回原文确认完整 SQL。

# 风险点

- 输入 Hive 字段必须满足 pipeline 标准字段要求，source_id/id 唯一性需自行保证。
- es_index 决定召回版本，配置错误会召回错误数据。
- 原文部分截图/Kibana pattern 步骤未 OCR，按 raw notes 保留 TODO。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-tool-recall-dedup-persist-postprocess.md`
