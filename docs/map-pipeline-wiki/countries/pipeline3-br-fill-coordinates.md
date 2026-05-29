---
title: pipeline-3.0 BR 补充坐标
status: source-captured
confidence: medium
page_type: country-runbook
source_page_title: pipeline-3.0 BR 补充坐标
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-br-fill-coordinates.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline-3.0 BR 补充坐标

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 需求
- 实现方法
- 操作方法
- 操作历史
- br 很多原始数据缺少坐标。算法同学能够挖掘出出一部分坐标，按照某种映射方式，补充坐标
- 目前支持2中映射方法
- admin + street 进行映射
- zipcode进行映射
- 需求文档：
- BR 无坐标原始地址增加street匹配需求
- pipeline流程
- br 数据在std初始阶段，不过滤掉无坐标数据
- 在完成地址标准化之后，再补充坐标，补充顺序为
- 能否通过admin + street 找到坐标，如果能，补充坐标，如果不能：
- 使用zipcode 找坐标，如果能，补充坐标，如果不能，过滤掉该数据
- 操作
- 将admin + street → 坐标 数据灌入hbase
- 将zicode → 坐标 数据灌入hbase
- Hbase 表
- zipcode 映射表：MAP:map_poi__br_zipcode_latlng_mapping
- admin+street 映射表：
- 8月下旬 已经上线使用zipcode补充坐标功能功能
- 原始数据：map_poi.dwd_spx_order_zipcode_df， 条件为
- region = 'br' and grass_date = '20240818'
- 使用admin+street 补充坐标功能暂未开发，计划11月倒数第二周开发
- 目前暂时不需要针对特定数据进行冲刷
- 无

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

- `raw/confluence/map-team/pipeline3-br-fill-coordinates.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2533993545
