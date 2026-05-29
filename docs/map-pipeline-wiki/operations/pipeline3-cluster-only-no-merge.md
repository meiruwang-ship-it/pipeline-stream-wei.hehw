---
title: pipeline 3.0 - 只聚不融使用说明
status: source-captured
confidence: medium
page_type: runbook
source_page_title: pipeline 3.0 - 只聚不融使用说明
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-cluster-only-no-merge.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline 3.0 - 只聚不融使用说明

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 主要功能
- 数据准备
- 发送数据
- 查看trace
- 落盘数据到hive
- 最终结果
- 升级改动
- TH 改动 20260506
- 使用pipeline对地址进行标准化
- 使用pipeline对地址召回与判重打分，给出聚合结果
- 需要按照如下字段提供数据
- source_id： 必填， 需要保证唯一性
- region: 必填，地区代码， ID、BR、VN、PH、TH、MY、TW
- raw_address:  必填，原始地址
- admin_division_1： 必填
- admin_division_2： 必填
- 注：非官方admin可填入坐标数据使用rgc召回结果。
- latitude：0.0
- longitude：0.0
- 使用如下notebook发送数据到pipeline
- send_kafka_to_test_std_simple.ipynb
- 需要记录发生数据时的version，最后获取结果数据时可以作为筛选条件
- 任务位置：
- 任务参数：
- 需要填写grass_date与timestamp，
- grass_date 就是当天的日期
- timestamp 需要填写数据发生时间，尽量向过去偏移一点，保证所有数据都能够被解析
- 例如 --grass_date 2024-10-29 --timpstamp "2024-10-29 14:40:00"， 代表在2024-10-29 这天的14:40:00 之后发出了数据，将这个时间点之后的数据进行落盘、解析
- 保存并执行任务
- 等待任务执行成功
- 表名：map_poi.app_pipeline_parse_std_extent_output_d
- sql：
- select *
- from map_poi.app_pipeline_parse_std_extent_output_d
- where grass_date = '2024-10-25'
- and version = 'test_20241025-1117'
- limit 5;
- 数据格式
- 这个表内就是标准的pp格式数据
- 中间数据
- 所有的中间数据都存放在pp的extra_info中，例如
- ods_id: 即为输入数据的source_id
- es召回数据， 字段：es_recall_data
- udf判重结果：字段：udf_result
- 聚合结果：agg_error_code_set，bind_to_existed_index 代表绑到已有index， 其index id在字段extent_binded_index中；as_new_index，则代表没有绑定到已有index
- 针对br地区，提供了top10召回数据和top1 的udf打分数据，字段为：br_recall_info
- 样例数据：
- pp
- {
- "pp_id": "03BRnAJLEGTyMrmmoL",
- "is_deleted": false,
- "place_type": 1,
- "extra_info": {
- "admin_division_1": "São Paulo",
- "ner_result_json": "",
- "es_recall_num": "30",
- "es_index": "map_pipeline_index_br",
- "ods_id": "user_fe72256949f2a0210a6f47a49f529d6be82b484628b07c06f11c90a52c5add40",
- "admin_division_4": "",
- "admin_division_2": "Monte Alto",
- "admin_division_3": "Vila gadine",
- "raw_address": "7 de setembro, 397",
- "extent_only_need_std": "no",
- "br_query": "SearchRequest: POST /map_pipeline_index_br/_search?routing\u003dMonte+Alto\u0026typed_keys\u003dtrue {\"query\":{\"bool\":{\"filter\":[{\"term\":{\"address.admin_division_1\":{\"value\":\"São Paulo\"}}},{\"term\":{\"address.adm…
- "extent_binded_index": "75BR2GjlrvF2aKLpaj",
- "extent_from_module": "aggregate_module",
- "agg_has_error": "false",
- "trace_id": "user_fe72256949f2a0210a6f47a49f529d6be82b484628b07c06f11c90a52c5add40",
- "es_recall_data": "[{\"place_id\":\"75BR2GjlrvF2aKLpaj\",\"address\":{\"admin_division_1\":\"São Paulo\",\"admin_division_2\":\"Monte Alto\",\"admin_division_3\":\"\",\"street\":\"Rua 7 De Setembro\",\"street_name\":\"Rua 7 De Setembro\",\"…
- "udf_result": "{\"75BR2GjlrvF2aKLpaj\": {\"score\": 1.0, \"status_code\": 0, \"error_info\": null, \"single_cal_time_ms\": 1, \"time_cost_statistics\": 0, \"service_request\": \"no_request\", \"algo_version\": \"1.4.7\", \"algo_file\": \"/m…
- "agg_error_code_set": "bind_to_existed_index",
- "br_recall_info": "[{\"place_id\":\"75BR2GjlrvF2aKLpaj\",\"fmt_address\":\"Rua 7 De Setembro, 397, Monte Alto-São Paulo, 15910-000, Brasil\",\"lat\":-21.2584355,\"lon\":-48.489022,\"es_score\":40.87886,\"udf_score\":0.0},{\"place_id\":\"\",…
- },
- "common_info": {
- "confidence": 0,
- "copyright": true,
- "source_name": "statistics",
- "source_version": "test_20241029-1148"
- "poi_info": {
- "name_info": {
- …（raw 中还有 63 行，结构化页只保留前 80 行要点；完整正文见 raw）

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

- `raw/confluence/map-team/pipeline3-cluster-only-no-merge.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2510707229
