---
title: Pipeline3.0 - Hbase/Hive数据同步
status: source-captured
confidence: medium
page_type: query-guide
source_page_title: Pipeline3.0 - Hbase/Hive数据同步
canonical_parent: https://confluence.shopee.io/pages/viewpage.action?pageId=795446499
confluence_url: https://confluence.shopee.io/pages/viewpage.action?pageId=2521548058
sources:
  - raw/confluence/map-team/pipeline3-hbase-hivedata-sync.md
  - raw/confluence/map-team/engineering-ops-handbook-page-tree.md
last_captured: 2026-05-21
---

# Pipeline3.0 - Hbase/Hive数据同步

# TL;DR

本页用于 Pipeline3.0 关系数据在 Hive 与 HBase 之间同步/重灌：

- Hive to HBase：将关系数据从 Hive 重灌到 HBase。
- HBase to Hive：从关系/零件库/母库 HBase 数据生成 Hive 版本。

该流程包含 HBase 表清理（Truncate）和平台任务触发，存在生产数据风险。执行前必须确认国家、表名、版本记录和权限。

# 查询目的

- 在版本重灌场景下清理目标 HBase 表并重新注入 Hive 数据。
- 将 HBase 关系/零件库/母库数据同步回 Hive 并生成版本。
- 为 Pipeline3.0 数据排查提供 HBase/Hive 之间的一致性检查路径。

# 适用场景

- 关系数据需要从 Hive 重新灌入 HBase。
- 某个国家/region 的 HBase 关系表需要按版本重建。
- 需要从 HBase 同步、解析、加工出 Hive 版本。
- 需要在 DataHub/RAM 平台上处理已部署的同步或离线加工任务。

# 前置条件 / 权限

- 能访问 RAM 平台，并具备对应 HBase 表的管理/Truncate 权限。
- 能访问 DataHub 平台，并能 unfreeze / trigger 对应同步任务和离线加工任务。
- 已确认版本记录表中对应的 `grass_date`、`region`、是否读旧表等信息。
- 已确认目标 HBase 表名，避免误清理其他国家或未分 region 的表。
- 需要个人 RAM 用户名和密码作为脚本参数；不要把实际密码写入本 wiki 或聊天。
- TODO(人工确认): RAM 平台入口 URL、DataHub 平台入口 URL、版本记录表位置。

# 输入参数

Hive to HBase 脚本参数：

- `grass_date`: 参照版本记录表，输入对应版本的 grass_date。
- `region`: 参照版本记录表，输入对应版本的 region；如需注入未分国家的 HBase 表，例如 `MAP:map_poi__index_pps_relationship`，region 输入 `DEFAULT`。
- `read_from_old_table`: 是否从 HBase 分表之前的版本读入数据；枚举值 `true` / `false`。
  - `true`: 从 HBase 分表之前的版本注入数据。
  - `false`: 从 HBase 分表之后的版本注入数据。
  - 各国家分表的起始记录需参照版本记录表。
- `RAM_USERNAME`: RAM 平台个人用户名。
- `RAM_PASSWORD`: RAM 平台个人密码；实际值必须由执行人临时输入，不得保存到 wiki。

版本重灌场景下需清理的 HBase 表：

- ID:
  - `MAP:map_poi__index_index_relationship_id`
  - `MAP:map_poi__index_pps_relationship_id`
  - `MAP:map_poi__ods_pp_mapping_id`
  - `MAP:map_poi__pp_indexs_reverse_relationship_id`
  - `MAP:map_poi__pp_index_relationship_id`
  - `MAP:map_poi__pp_layer_id`
  - `MAP:map_poi__index_id`
  - 备注：`MAP:map_poi__ods_id` 视情况处理。
- VN:
  - `MAP:map_poi__index_index_relationship_vn`
  - `MAP:map_poi__index_pps_relationship_vn`
  - `MAP:map_poi__ods_pp_mapping_vn`
  - `MAP:map_poi__pp_indexs_reverse_relationship_vn`
  - `MAP:map_poi__pp_index_relationship_vn`
  - `MAP:map_poi__pp_layer_vn`
  - `MAP:map_poi__index_vn`
  - `MAP:map_poi__ods_vn` 视情况处理。
- BR / TH / MY / TW / PH / 未分 region: 表名详见 raw 原文，结构与上述 region 类似。

# 查询入口

- RAM 平台：用于选择 HBase 表并执行 Truncate。
- DataHub 平台：用于输入 HBase 表名，unfreeze 同步任务和离线加工任务，必要时 trigger 立即执行。
- TODO(人工确认): 具体平台链接和任务名称没有在复制文本中完整呈现。

# 查询步骤

## Hive to HBase

1. 明确目标国家/region 与目标版本。
2. 在版本记录表中确认 `grass_date`、`region`、分表前/后版本信息。
3. 在 RAM 平台选择对应 HBase 表。
4. 点击 `Truncate` 清理目标表。
5. 打开已部署在平台上的关系数据注入脚本。
6. 输入脚本参数：`grass_date`、`region`、`read_from_old_table`、`RAM_USERNAME`、`RAM_PASSWORD`。
7. 执行脚本，等待任务完成。
8. 查询 HBase 或下游结果确认数据已重新写入。

## HBase to Hive

1. 根据国家/region 选择需要同步的 HBase 表名。
2. 在 DataHub 平台找到对应同步任务和离线加工任务。
3. 将对应任务 unfreeze。
4. 默认情况下，第二天凌晨 HBase 数据会自动触发同步。
5. 如需当天立即执行，在 unfreeze 后点击对应任务的 `trigger` 按钮。
6. 等待同步与离线加工完成。
7. 第二天数据 check 无问题后，将对应分区与改动信息记录到版本记录表。

# 结果解读

- Hive to HBase 成功：目标 HBase 表在清理后被重新注入，目标关系数据可查询。
- HBase to Hive 成功：Hive 侧生成对应版本/分区，且数据 check 通过。
- 如果 HBase 表清理后未重新注入成功，会造成目标 region 数据短期不可用；必须按风险流程处理。

# 验证与交叉检查

- 检查平台任务状态是否成功。
- 对目标 HBase 表抽样查询关键 row / POI 关系数据。
- 检查 Hive 分区或版本是否生成。
- 与版本记录表核对 `grass_date`、region、分区、改动信息。
- 对数据量进行前后对比，确认无异常骤降/骤增。

# 风险点

- `Truncate` 是破坏性操作，清错表会直接删除目标 HBase 表数据。
- 国家/region 表名相似，容易误选，例如未分 region 表与国家分表。
- `MAP:map_poi__ods_*` 表在原文中标注“视情况处理”，不得默认清理。
- `read_from_old_table` 选择错误会导致读入错误版本。
- RAM 密码属于敏感信息，不得写入 wiki、日志或聊天。
- DataHub unfreeze / trigger 可能影响生产同步节奏，执行前需确认变更窗口。

# 常见问题

- TODO(人工确认): RAM 上 `Truncate` 的二次确认/审批机制。
- TODO(人工确认): 同步任务和离线加工任务的具体命名规则。
- TODO(人工确认): 数据 check 的 SQL / HBase 查询样例。

# 相关页面

- [Pipeline3.0 - pp2index/index2pps 关系异常修复与重融](../operations/pipeline3-pp-index-relationship-repair-refusion.md)
- [Pipeline3.0 - ES 数据查询](pipeline3-es-data-query.md)
- [Pipeline3.0-POI与门址数据查询分析（es+kibana 使用手册）](pipeline3-poi-addressdata-query-es-kibana.md)
- [工程操作手册父页面](../raw/confluence/map-team/engineering-ops-handbook-page-tree.md)

# 原始资料

- `raw/confluence/map-team/pipeline3-hbase-hivedata-sync.md`
- Confluence: `https://confluence.shopee.io/pages/viewpage.action?pageId=2521548058`
