---
title: Pipeline3.0-父子点数据操作规范
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline3.0-父子点数据操作规范
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-parent-child-poi.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0-父子点数据操作规范

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 父子点入库架构设计
- 设计文档
- 操作规范
- 入库
- 提供数据规格
- latitude
- double
- 维度（因父子点数据需要使用经纬度反填admin信息，所以数据提供方需保证经纬度信息可正确调用rgc服务并输出admin信息）
- 是
- cls_id
- string
- 聚簇id
- node_tp
- string（枚举值）
- parent/child（同一簇内只可以有一个parent）
- data_tp
- 数据标签，没有可忽略
- 否
- index_id
- 暂为配置平台保留，没有可忽略
- 发数逻辑（模板）：https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=6420000
- 离线关系数据生成并写入hdfs逻辑（模板）：https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=8649222
- 多批次父子点数据入库注意事项：多批次父子点入库数据需保证父子簇完全隔离，如果父子簇存在重合，需将对应簇已入库的数据完全下线后重新入库；
- 下线
- 父子点下线遵从零件下线的原则，由零件下线触发成品重融，进而修改成品，而非直接修改成品；
- 字段	类型	含义	生成模板（仅供参考）
- pp_id	string	零件id	select t1.pp_id,index_id,cls_id,node_tp,source,region
- from
- (select ods_id,split(ods_id,'_')[1] as poiid,pp_id,index_id,source,region
- from map_poi.dwd_pipeline_id_mapping_daily
- where grass_date = '2025-04-10'
- and region = 'ID'
- and source = 'parentwithchild') t1
- inner join
- (select pp_id,extra_info['cls_id'] as cls_id,extra_info['node_tp'] as node_tp
- from map_poi.app_pipeline_parse_map_poi__pp_layer_d
- where grass_date='2025-04-10' and region = 'ID'
- and common_info.source_name = 'parentwithchild'
- ) t2
- on t1.pp_id = t2.pp_id
- index_id	string	成品id
- source	string	零件源名称
- region	string	国家
- cls_id	string	聚簇id
- 需要下线父子点零件的node_tp，枚举值：parent/child（同一簇内只可以有一个parent）
- 发数逻辑（模板）：https://datasuite.shopee.io/studio?project_code=map_poi&asset_id=8743705
- 下线注意事项
- 若将某个父子簇内的所有子节点下线，对应簇内的父节点也需要下线；
- 若将某个父子簇内的父节点下线，对应簇内的所有子节点也需要下线；
- 下线逻辑整体需要先下线子节点，后下线父节点。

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

- `raw/confluence/map-team/pipeline3-parent-child-poi.md`
- Confluence URL: https://confluence.shopee.io/display/MAP/Pipeline3.0-%E7%88%B6%E5%AD%90%E7%82%B9%E6%95%B0%E6%8D%AE%E6%93%8D%E4%BD%9C%E8%A7%84%E8%8C%83
