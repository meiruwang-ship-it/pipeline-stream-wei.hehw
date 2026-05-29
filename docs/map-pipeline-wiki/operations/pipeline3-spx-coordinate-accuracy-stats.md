---
title: pipeline3.0 - spx 坐标准确率统计
status: source-captured
confidence: medium
page_type: runbook
source_page_title: pipeline3.0 - spx 坐标准确率统计
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-spx-coordinate-accuracy-stats.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - spx 坐标准确率统计

# TL;DR

使用 SPX 订单数据进行 pipeline 召回判重，验证坐标准确率并输出统计结果；PH/TH/MY/ID/BR 支持宽表输出，部分国家支持指标表。

# 适用场景

- 数据发版后基于 SPX 数据验证坐标准确率。
- 输出宽表和坐标准确率统计指标。

# 前置条件 / 权限

- 能抽取 SPX 订单数据并发送到 pipeline。
- 能解析 pipeline 召回数据并写入 Hive。
- 需要访问 dev_map_poi/map_poi 相关统计表。

# 输入参数

- grass_date
- region
- version
- SPX order 信息表
- SPX zone 表最新分区

# 操作步骤

- 抽取 SPX 订单数据并发送到 pipeline。
- Pipeline 对订单数据进行标准化、召回、判重并记录数据。
- 解析 pipeline 处理后数据，写入 Hive。
- 对解析后数据进行宽表输出和指标计算。
- PH：T+1 例行，无需干预。
- TH/ID/MY：参数指定 grass_date、region、version；必要时调整 SPX 样本表筛选逻辑和 zone 表分区。
- BR：仅输出宽表，不输出指标表。

# 验证步骤

- 宽表：dev_map_poi.dwd_aggregate_spx_recall_record_daily 或 map_poi.dwd_aggregate_spx_recall_record_daily。
- 指标表：dev_map_poi.app_aggregate_spx_statics_record_daily 或 map_poi.app_aggregate_spx_statics_record_daily。
- 检查国家维度是否按原文矩阵输出宽表/指标。

# 风险点

- TH/ID/MY 可能需要改代码筛选逻辑和 zone 分区，不能直接套 PH 例行流程。
- BR 不输出指标，避免误查不存在的指标结果。
- SPX 最新 zone 分区需要向 SPX 同学确认。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-spx-coordinate-accuracy-stats.md`
