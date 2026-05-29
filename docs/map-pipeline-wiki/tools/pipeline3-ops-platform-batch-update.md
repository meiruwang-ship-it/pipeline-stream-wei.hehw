---
title: pipeline3.0 - 运营平台支持批量更新数据
status: source-captured
confidence: medium
page_type: tool-guide
source_page_title: pipeline3.0 - 运营平台支持批量更新数据
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
sources:
  - raw/confluence/map-team/pipeline3-ops-platform-batch-update.md
updated: 2026-05-21T19:07:19+08:00
---

# pipeline3.0 - 运营平台支持批量更新数据

# TL;DR

已从 Confluence 子页面采集正文并保存 raw。以下结构化内容为 copy-all 文本抽取的 grounded 要点；涉及截图、红框、按钮位置、展开源码或外部链接的细节不臆测，保留 TODO(人工确认)。

# 适用场景

TODO(人工确认): 已采集正文，下面“Confluence 正文要点”可用于判断适用场景；由于本轮为批量补抓，尚未人工逐段重写成最终 runbook。

# Confluence 正文要点

- 主要目标
- 处理流程
- 支持的修改内容
- 数据格式
- 数据表字段
- 数据管理
- 按照运营平台的数据更新流程，支持算法批量修正数据
- 获取批量待修改数据
- 按照运营平台的处理流程处理数据
- 注意：这个功能会自动跳过人工审核不收
- admin
- pfmt与fmt （ner 切词，然后拼接）
- 直接覆盖fmt （直接使用提交的adress覆盖fmt）
- short_name（如果是子点）
- 坐标
- polygon
- {
- "index_id": "2dBRxd191duYKxLLKL",
- "region": "BR",
- "admin_division_1": "Bahia",
- "admin_division_2": "Mascote",
- "admin_division_3": "Pimenta",
- "admin_division_4": "",
- "address": "Juviniano De Moura, 35, Pimenta, Mascote-Bahia, 45870-000, Brasil",
- "use_addresss_as_fmt": "no",
- "short_name": "short name one",
- "latitude": -15.48482,
- "longitude": -39.40759,
- "polygon": ""
- }
- 注意：提供数据时，除了要修改的字段，其他字段必须是从原有index上面继承原始值
- polygon， short_name 在extra_info里面，如果extra_info里面不包括这个key，直接在对应的字段填写空字符串即可
- data： json， 即上面数据格式的数据
- region： ID/MY/TH.....
- data_version:  日期，主要为了筛选、记录数据集合， %Y%m%d_%H%M%S （主要为了固定hive表，每次只需要按照此字段筛选数据即可）
- 原始数据写入hive表
- hive 表： map_poi.poi_platform_batch_update_raw_data
- 读取外部提供的原始数据，符合约定数据格式的json数据
- 存储读取的json数据到map_poi.poi_platform_batch_update_raw_data
- 封装下发给access的json数据，并下发给access模块
- 注意，数据格式与运营平台要保持一致，并设置为可以跳过人工approve环境
- 标准化处理数据
- 运营平台接收标准化发送的需要转发的消息，下发给control
- control & fusiong & distribute 模块处理数据
- 主要工作
- 开发读取原始数据并保存到hive表的逻辑，封装下发给pipeline的消息并发送给access。部署DI平台
- 标准化改造，支持跳过approve
- 运营平台改造，支持跳过approve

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

- `raw/confluence/map-team/pipeline3-ops-platform-batch-update.md`
- Confluence URL: https://confluence.shopee.io/pages/viewpage.action?pageId=3010082068
