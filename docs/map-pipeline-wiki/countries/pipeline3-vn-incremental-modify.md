---
title: pipeline 3.0-VN内部源增量数据修改坐标
status: source-captured
confidence: medium
page_type: country-runbook
source_page_title: pipeline 3.0-VN内部源增量数据修改坐标
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-vn-incremental-modify.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline 3.0-VN内部源增量数据修改坐标

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 背景：VN内部源数据存在坐标错误问题，为解决此问题，算法侧会基于每日的增量数据重新挖掘坐标。
- T+2入库流程（老）：
- 抽取各源增量数据——》发送到pipeline
- T+2入库流程（新）：
- 抽取各源增量数据——》hengmiao修改坐标——》发送到pipeline——》标准化逻辑调整（拦截调整+坐标置信度调整）
- 增量抽取离线任务：
- user源：map_poi.studio_4001268
- https://datasuite.shopee.io/scheduler/task/map_poi.studio_4001268/matrix?project_code=map_poi
- spx源：map_poi.studio_6104163
- https://datasuite.shopee.io/scheduler/task/map_poi.studio_6104163/matrix?project_code=map_poi
- foodyaggregate and foodynoaggregate源：map_poi.studio_8509921
- https://datasuite.shopee.io/scheduler/task/map_poi.studio_8509921/matrix?project_code=map_poi
- 待调整项：
- VN例行发数调整：从统一的发数任务中拆出，入库数据从离线抽取数据（hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN）调整为hengmiao处理后的数据
- VN全量合并调整：从离线抽取数据（hdfs://R2/projects/map_poi/hive/dev_map_poi/stream_pipeline_ods_tmp_3/region=VN）调整为hengmiao处理后的数据
- VN access逻辑调整：三个源schema要增加字段（is_delete, delete_reason, loc_confidence）
- VN标准化逻辑调整：
- 坐标置信度：优先取hengmiao提供的，如果为空则复用原有逻辑
- 拦截规则：is_delete为true直接拦截，且拦截原因（delete_reason）在extra_info中可查
- 修改坐标流程：VN 坐标接入
- 输入: hdfs 路径
- 输出：hive 表： dev_map_poi.pipeline_ods_preprocess_vn
- content_str	str	hdfs 原始数据增加以下字段
- source_name, modified_lat, modified_lon,
- loc_confidence, method, is_deleted, delete_reason, 这些字段在content_str中的key都为 algo_xy_{字段名}
- grass_date	str	hdfs 原始数据
- source_name	str	不同的数据来源，字段值来源于hdfs路径
- modified_lat	double	修改后的坐标（入库使用的坐标）
- modified_lon	double	修改后的坐标（入库使用的坐标）
- loc_confidence	int	修改后坐标的置信度
- is_deleted	int	该条数据是否应该被拦截，枚举值(1: 拦截 0:不拦截)
- delete_reason	str	被拦截原因
- method	str	修改后坐标的生成方式
- ext	str	json str 形式，预留字段
- original_content_str	str	hdfs 原始数据
- 待确认项：@hengmiao
- 坐标是直接覆盖各源原有字段，无需额外关注？
- 入库坐标直接使用 lat/lng 这两个字段的值
- 增加的三个字段名及类型分别为？是否可以直接放到content_str里，这样就可以直接入库，默认content_str是接入pipeline的所有信息
- STD逻辑开发：@[REDACTED_EMAIL]
- 判断是否为需要新逻辑处理的数据
- 是需要新逻辑处理的数据
- 更改Rgc使用的坐标为modified_lat、modified_lon
- 更改默认置信度为loc_confidence的值
- 根据is_deleted判断是否需要拦截
- 记录delete_reason到extra_info中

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

- `raw/confluence/map-team/pipeline3-vn-incremental-modify.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=3054919212
