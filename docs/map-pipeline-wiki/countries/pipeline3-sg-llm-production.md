---
title: pipeline3.0 - 使用LLM进行SG数据生产
status: source-captured
confidence: medium
page_type: country-runbook
source_page_title: pipeline3.0 - 使用LLM进行SG数据生产
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-sg-llm-production.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - 使用LLM进行SG数据生产

# TL;DR

SG 数据生产尝试用 LLM 做地址标准化和相似度分析：原始地址 → LLM 标准化 → 规则过滤 → LLM 相似度分析 → zipcode 验证/补充。

# 适用场景

- SG 地址生产新流程。
- 使用 LLM 处理标准化、相似度、zipcode 校验/补充。

# 前置条件 / 权限

- 需要 SG 数据源：user/google/google_crawler/grab_crawler/sg_official_zipcode/poi_platform 等。
- 需要 LLM 调用、准入、标准化、总控、聚合、融合、后台 API、落盘各模块协同。

# 输入参数

- 原始地址信息
- Singapore postal code
- Block/House number、Street name、Unit number、Building name 等地址成分
- 各数据源量级和字段分布

# 操作步骤

- 对原始地址使用 LLM 标准化。
- 对标准化后数据做规则过滤。
- 对过滤后数据使用 LLM 做相似度分析。
- 对标准数据进行 zipcode 验证、补充。
- 按任务划分推进：资源准备、发 access、全流程新字段、准入、标准化、总控、聚合、融合、后台 API、落盘。

# 验证步骤

- 检查 SG 数据源量级与 Index 总量。
- 检查字段分布与地址成分解析。
- 检查各模块输出是否进入后续准入/聚合/融合/落盘。
- TODO(人工确认): 原文很长且包含后续细节，需要进一步逐段整理。

# 风险点

- LLM 结果不可直接视为确定标准化结果，需要规则和 zipcode 校验。
- 新加坡地址格式复杂，unit/building/postal code 缺失会影响聚合与相似度。
- 原文包含人员任务划分，已保留为协作背景，不作为权限或 owner 的最终事实。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-sg-llm-production.md`
