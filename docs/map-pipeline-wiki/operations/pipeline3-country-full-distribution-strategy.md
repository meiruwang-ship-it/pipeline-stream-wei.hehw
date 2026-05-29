---
title: pipeline3.0 - 各国家全量分发处理策略记录
status: source-captured
confidence: medium
page_type: runbook
source_page_title: pipeline3.0 - 各国家全量分发处理策略记录
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-country-full-distribution-strategy.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - 各国家全量分发处理策略记录

# TL;DR

该页记录各国家全量分发处理策略差异，包括 ID 新老 id 转换、MY/VN/TH/BR/SG 的限定逻辑和拦截条件。

# 适用场景

- 全量分发处理策略确认。
- 国家差异化过滤/拦截/转换逻辑查阅。

# 前置条件 / 权限

- 需要理解 extra_info、admin_info、index_id、location_info.center.confidence 等字段。
- 需要确认具体分发任务/代码位置，原文未在 copy-all 中给出。

# 输入参数

- region：ID/PH/MY/VN/TH/BR/TW/SG
- index_id
- extra_info JSON 字段
- admin_info.admin_division
- location_info.center.confidence

# 操作步骤

- ID：涉及新老 id 转换 regen_indexid。
- MY：完整度为 1 的数据也进行拦截；原文给出 extra_info data_mining_rgc_dedup level 判断。
- VN：限定 data_mining_vip_dedup_soft_delete、data_mining_admin_filter、admin_division_3 空值，并排除一批 index_id。
- TH：限定 not array_contains(map_keys(extra_info), data_mining_gac_ignored)。
- BR：限定 location_info.center.confidence > 5；BR 数据处理流程需处理 zipcode 补坐标。
- SG：限定 not array_contains(map_keys(extra_info), data_mining_rgc_ignored)。

# 验证步骤

- 对各国家策略应用后的输出量级做国家维度核对。
- 针对原文 SQL/表达式逐条确认是否已进入线上代码/任务。

# 风险点

- 该页主要是策略记录，不是完整操作手册。
- VN 中硬编码 index_id 列表需谨慎维护，避免重复/过期。
- 国家策略差异大，不能跨国家复用。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-country-full-distribution-strategy.md`
