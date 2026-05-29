---
title: Pipeline3.0 - 数据重刷
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline3.0 - 数据重刷
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-data-refresh.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0 - 数据重刷

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 主要操作：
- 数据准备
- 清空hbase 与重注入hbase
- hbase 数据清空
- 进行RAM-Hbase管理平台：https://datasuite.shopee.io/ram/project-management?code=map_poi&tab=11
- 选取需要清空数据的hbase table，点击”Truncate“进行数据清空；
- 点击”view metrics“，检查数据清空进度，待数据清空就可进行数据注入；
- hbase 数据注入
- 关系数据注入：relationhbaseBatch.sh
- pp/index注入： hbaseBatch.sh
- 注：上述两个任务不可同时执行，需串行
- 清空ES与重注入ES
- es注入说明
- Flink任务确认
- 各模块确保prod 环境flink任务正常运行
- 数据发送
- 离线准备与发数据
- 确定要重刷的数据范围（全量重刷/刷某个指定源）
- 确定重刷国家全量表对应的时间分区（1.已入库）
- 修改重刷国家对应的发数脚本
- run重刷国家对应的发数任务
- 数据备份
- 数据解析
- 数据检查
- 例行统计
- 具体操作参考此说明：Pipeline3.0- 覆盖度统计
- 数据发布
- 统计发布量级
- 发布数据，并与PM明确版本号；
- 在版本记录文档中做好版本记录。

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

- [Pipeline3.0 - pp2index/index2pps 关系异常修复与重融](pipeline3-pp-index-relationship-repair-refusion.md)
- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-data-refresh.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2306378663
