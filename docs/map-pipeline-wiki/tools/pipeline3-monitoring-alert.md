---
title: pipeline3.0 - 指标监控告警平台
status: source-captured
confidence: high
page_type: tool-guide
source_page_title: pipeline3.0 - 指标监控告警平台
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-monitoring-alert.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - 指标监控告警平台

# TL;DR

指标监控告警平台入口在 DataSuite Dashboard，包含字段覆盖、准入过滤、重复检测、文本覆盖率、SPX 坐标 zone 准确率、每日新入和分发库统计。

# 适用场景

- 查看 Pipeline3.0 数据质量/入库/覆盖/分发监控。
- 排查每日新入指标不一致、缺失量异常。

# 前置条件 / 权限

- DataSuite Dashboard 访问权限。
- 相关指标表/trace/Kibana 或数据抽取权限。

# 输入参数

- Dashboard URL
- region/source
- 文本覆盖率阈值
- unique_id、pp_id、ods_id、index_id 等排查字段

# 操作步骤

- 打开看板：https://datasuite.shopee.io/dashboard/dashboard/6eb45866-fab6-4f66-a700-5a433661d85b/normal?page=0。
- 查看字段覆盖、准入过滤、重复检测、文本覆盖率、SPX 坐标 zone 准确率。
- 文本覆盖率历史告警通过 Seatalk 群，按国家/源配置 ratio 阈值。
- 每日新入包含待入库量、入库检查、实际入库量（非 data_mining）、实际入库量（data_mining）。
- 待入库量：基于原始库，统计每日新增原始数据。
- 入库检查：基于 PP 库，统计每日新增原始数据是否都入 PP。
- 实际入库量：基于关系库，统计 ODS 是否绑定 index_id。
- 指标不一致时按原文列举原因排查：补推数据、复制数据、关系库同步失败、脏数据、NPE 等。

# 验证步骤

- 对比待入库量、入库检查、实际入库量。
- 缺失量不为 0 时抽取未进入 PP 库的 unique_id，找发数批次和日志，判断未处理模块。
- 使用 trace 定位 standard 等模块是否处理。

# 风险点

- 截图中的看板位置、红框、展开源码等未完整 OCR。
- 指标异常可能来自补推、复制、关系库同步失败或脏数据，不要只看单个指标下结论。
- 联系人邮箱已在 raw 中脱敏。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-monitoring-alert.md`
