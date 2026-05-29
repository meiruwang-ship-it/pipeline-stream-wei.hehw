---
title: Pipeline3.0-热度对外输出
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline3.0-热度对外输出
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-hotness.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0-热度对外输出

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 1.pipeline发布地址标签表
- 1）模型设计
- 2）建表语句
- 3）任务及更新执行
- 模型英文名称	map_poi.app_pipeline_index_tags_da（pipeline发布地址标签表）
- 字段名	字段类型	字段注释	备注
- index_id	string	对应发布库index_id
- source	string	提供发布地址的数据源
- confidence	string	发布地址置信度
- foody_order_cnt	string	发布地址关联到的foody订单量
- sls_order_cnt	string	发布地址关联到的sls订单量	用于支持新增需求：ID母库热度统计增加SLS订单量
- foody_user_cnt	string	发布地址关联到的foody用户量
- mkp_user_cnt	string	发布地址关联到的marketplace用户量
- sls_user_cnt	string	发布地址关联到的sls用户量	240613新增字段，用于支持新增需求：ID母库热度统计增加SLS订单量
- region	string	国家分区
- grass_date	string	发布版本
- 展开源码
- VN：
- https://datasuite.shopee.io/scheduler/task/map_poi.studio_6436561/matrix?project_code=map_poi
- ID：
- https://datasuite.shopee.io/scheduler/task/map_poi.studio_6450182/matrix?project_code=map_poi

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

- `raw/confluence/map-team/pipeline3-hotness.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2316732220
