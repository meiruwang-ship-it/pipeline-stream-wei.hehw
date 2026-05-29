---
title: pipeline3.0 - BR 校验&修改&补充zipcode流程
status: source-captured
confidence: medium
page_type: country-runbook
source_page_title: pipeline3.0 - BR 校验&修改&补充zipcode流程
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-br-validate-modify-zipcode-flow.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - BR 校验&修改&补充zipcode流程

# TL;DR

BR zipcode 流程包含冷启动一次性工作和 zipcode 更新触发工作；核心是官方 zipcode 列表、ad1/ad2+坐标到 zipcode 映射、HBase 注入、筛选 PP 并重刷。

# 适用场景

- BR zipcode 校验、修改、补充。
- BR 官方 zipcode 更新后触发离线任务和重刷。

# 前置条件 / 权限

- 需要 BR 官方 zipcode 列表来源。
- 需要服务侧官方抽取数据并转换落盘 Hive 的能力。
- 需要向 HBase 注入 ad1/ad2+坐标到 zipcode 映射数据的权限。
- 需要可筛选并重刷待调整 PP。

# 输入参数

- 数据 release 版本
- region
- 执行环境
- PP 原始数据/官方 zipcode 列表/Hive 落盘数据

# 操作步骤

- 冷启动：生产 BR 官方 zipcode 列表。
- 从服务侧官方抽取数据并转换，落盘 Hive。
- 生产 ad1/ad2 + 坐标到 zipcode 的映射数据，并注入 HBase。
- 确保映射出的 zipcode 必须在官方 zipcode 列表中。
- 筛选需要调整的 PP，找到原始数据并重刷。
- Pipeline 中：空 zipcode 通过 ad1/ad2+坐标获取；找到则赋值 zipcode 并更新 pfmt/fmt。
- 有 zipcode 但不在官方列表时，置空后重新通过 ad1/ad2+坐标获取。
- zipcode 更新触发时：服务 API 接收 admin 通知，触发离线任务，重新生产官方列表、映射表并注入 HBase，重新筛选 PP 并重刷。

# 验证步骤

- 检查映射出的 zipcode 是否都在官方 zipcode 列表。
- 检查 HBase 映射表已重新注入。
- 检查被筛选 PP 是否完成重刷。
- 检查 pfmt/fmt 更新是否符合预期。

# 风险点

- 官方 zipcode 列表是准入标准，错误列表会污染后续映射。
- HBase 注入和 PP 重刷影响生产数据，执行前必须确认 region、版本和环境。
- 原文提到“背景文档”链接，但当前未展开采集，背景细节仍待确认。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-br-validate-modify-zipcode-flow.md`
