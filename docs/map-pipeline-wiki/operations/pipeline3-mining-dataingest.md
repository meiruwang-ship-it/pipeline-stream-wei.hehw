---
title: Pipeline3.0 - 挖掘数据入库操作手册
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline3.0 - 挖掘数据入库操作手册
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-mining-dataingest.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0 - 挖掘数据入库操作手册

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 1.修改ad3
- 1.1 准备数据
- 数据格式：
- level0-字段	level0-类型	level1-字段	level1-类型	说明
- fix_type	int
- 用来标记hot_fix类型，这个场景下指定为1即可
- address_info	struct	index_id	string	需要修改ad3的index_id
- admin_division_1	string	index_id对应的ad1
- admin_division_2	string	index_id对应的ad2
- admin_division_3	string	index_id需要修改后的ad3
- is_need_distribute	boolean	用来标记是否分发，true为是，false为否
- 样例：
- 展开源码
- 其中，is_need_distribute=true用来指定修改数据要分发，不需要分发
- 1.2 数据入库
- 发送脚本：
- address_std_send (5).py
- 需要将标红的地方替换成1.1准备好的数据
- 1.3 入库量级写入
- 如需看板上展示待入库量级，请将统计数据写入指定表中，写入逻辑：
- 2.修改坐标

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

- `raw/confluence/map-team/pipeline3-mining-dataingest.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2968452869
