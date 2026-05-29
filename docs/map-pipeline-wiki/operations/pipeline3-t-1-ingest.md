---
title: pipeline3.0 - T+1 入库数据
status: source-captured
confidence: high
page_type: runbook
source_page_title: pipeline3.0 - T+1 入库数据
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-t-1-ingest.md
updated: 2026-05-21T18:49:47+08:00
---

# pipeline3.0 - T+1 入库数据

# TL;DR

T+1 入库将各数据源按天预处理与落盘，再按 T+1 方式发送到 pipeline；支持版本管理、Hive 备份、覆盖/准入/重复/坐标准确率统计和备份清理。

# 适用场景

- PH/ID 等支持 T+1 的地区日常入库。
- 数据源预处理、发送、落盘、版本记录和统计对比。

# 前置条件 / 权限

- DataSuite/Scheduler 任务访问权限。
- Hive 表读写权限。
- 发布版本与 T+1 版本管理表权限。

# 输入参数

- grass_date
- region
- 数据源：PH user/google/spx；ID user/google/spx_driver/foody
- version=spx_xy_${GRASS_DATE} 等统计版本参数

# 操作步骤

- 数据预处理：按天预处理并落盘，不直接发送 pipeline，任务位置 //Workflows/pipeline_data_preprocess/。
- 发送：按 T+1 方式将预处理数据发送到 pipeline。
- 落盘：支持 T+1 的地区每天备份数据到新 grass_date 分区，并写入版本记录 Hive 表。
- PH 预处理任务：//Workflows/pipeline_data_preprocess/ph_preprocess/。
- ID 预处理任务：//Workflows/pipeline_data_preprocess/id_preprocess/。
- 维护发布版本表 map_poi.app_pipeline_release_version_manage_d。
- 维护 T+1 版本表 map_poi.app_pipeline_t1_version_manage_d。
- 执行字段覆盖、准入过滤、重复检测、覆盖率、坐标准确率统计对比。
- 按任务清理备份数据。

# 验证步骤

- 字段覆盖：dev_map_poi.field_cover_ratio_1d。
- 准入过滤：dev_map_poi.db_filter_check_1d。
- 重复检测：dev_map_poi.db_distinct_fmt_1d。
- 覆盖率：dev_map_poi.pipeline_stats_result / map_poi.pipeline_stats_result。
- 坐标准确率：map_poi.app_aggregate_spx_statics_record_daily。
- 检查发布版本/T+1 版本 Hive 表与 Excel/DataHub 同步任务。

# 风险点

- 发布版本和 T+1 版本表会影响后续统计口径。
- 不同国家数据源不同，不要混用 PH/ID 源配置。
- HDFS 备份清理需确认日期分区和地区，避免误删。

# 截图 / OCR notes

截图/OCR 说明见 raw 文件末尾；未 OCR 的图片细节保留 TODO(人工确认)。

# 相关页面

- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-t-1-ingest.md`
