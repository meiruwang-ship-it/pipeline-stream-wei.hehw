---
title: pipeline3.0 - VN 过滤PP（即pp黑名单）操作
status: source-captured
confidence: high
page_type: country-runbook
source_page_title: pipeline3.0 - VN 过滤PP（即pp黑名单）操作
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-vn-filter-pp-pp-blacklist.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - VN 过滤PP（即pp黑名单）操作

# TL;DR

VN PP 黑名单用于过滤挖掘出的 PP；std 模块查询 HBase 黑名单，命中则拦截。操作包括注入黑名单、重新入库对应 ODS。

# 适用场景

- VN AD1 数据过滤。
- 需要按 pp_id/reason 过滤 PP。

# 前置条件 / 权限

- 线上数据正常且未污染；若不能保证，需要重新注入最新版本数据。
- 各模块 Flink 任务已更新至最新。
- 需要 HBase 表 MAP:map_poi__vn_pp_to_filter 操作权限。

# 输入参数

- pp_id
- reason
- 待过滤 PP 数据源路径/需求文档
- ODS 重刷范围

# 操作步骤

- 与数据提供方确认待过滤 pp_id 和 reason。
- 更新 HBase 黑名单。
- 必要时清空 HBase 后重新注入。
- 数据源从需求文档获取并完成确认。
- 发送/重刷 pp_id 对应 ODS 数据。

# 验证步骤

- 检查 MAP:map_poi__vn_pp_to_filter 是否包含预期 pp_id/reason。
- 检查 std 模块是否按黑名单拦截。
- 核对实际处理数据量与需求提供量。

# 风险点

- 清空 HBase 是高风险操作，必须确认线上数据状态、表名、region 和最新版本。
- parentchild、vip_mining、data_mining 等来源是否处理需要单独确认。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-vn-filter-pp-pp-blacklist.md`
