---
title: Pipeline3.0 - address_std数据入库（ad3修改）
status: source-captured
confidence: medium
page_type: runbook
source_page_title: Pipeline3.0 - address_std数据入库（ad3修改）
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-address-std-ingest-ad3modify.md
updated: 2026-05-21T19:07:19+08:00
---

# Pipeline3.0 - address_std数据入库（ad3修改）

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 背景：
- address_std用于补充ad3数据，由vincent提供，用于补全母库中ad3缺失，提供数据格式如：{index_id:xxx, ad3:xxx}
- address_std入pipeline是通过hot_fix进行的，需要输入的数据格式如：
- {
- "index_id": "0001AR79IqKR0W0J",
- "admin_division_1": "จังหวัดชลบุรี",
- "admin_division_2": "อำเภอบางละมุง",
- "admin_division_3": "ตำบลหนองปรือ",
- "fix_type": "1",
- "address_info": {
- "admin_division_3": "ตำบลหนองปรือ"
- }
- 因此，在入库操作之前需将vincent提供的数据，通过关联母库处理成上述格式。
- 离线处理：
- address_std_send.py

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

- `raw/confluence/map-team/pipeline3-address-std-ingest-ad3modify.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=2730823098
